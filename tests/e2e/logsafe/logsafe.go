/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package logsafe masks credentials before the e2e suite writes them to logs.
//
// The e2e suite runs shell commands on remote hosts, and many of those commands carry a vCenter
// password inline (for example export GOVC_URL='https://user:password@host:443'). Test output is
// captured by CI and retained, so any command, or any error that quotes a command, must go through
// Cmd or Error before it is logged, and commands must be run through SSH.
//
// The masking itself lives in pkg/common/utils/logsafe so that its unit tests run with make unit.
// This package adds SSH, which needs the e2e framework.
package logsafe

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"golang.org/x/crypto/ssh"
	"k8s.io/apimachinery/pkg/util/wait"
	fssh "k8s.io/kubernetes/test/e2e/framework/ssh"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/utils/logsafe"
)

// Mask is the fixed placeholder written in place of a secret.
const Mask = logsafe.Mask

// Cmd returns cmd with credentials replaced by Mask.
func Cmd(cmd string) string { return logsafe.Cmd(cmd) }

// Error returns err with credentials masked in its message, keeping the original as its cause.
func Error(err error) error { return logsafe.Error(err) }

// ParseError returns a gcfg error with any quoted configuration value removed.
func ParseError(err error) error { return logsafe.ParseError(err) }

// sshBastionEnvKey optionally names an SSH bastion (host:port) to hop through before reaching host.
const sshBastionEnvKey = "KUBE_SSH_BASTION"

// sshTimeout bounds the TCP and SSH handshake of a single connection attempt.
const sshTimeout = 150 * time.Second

// sshDialInterval and sshDialTimeout bound how long SSH keeps retrying to establish the connection,
// matching fssh.SSH up to Kubernetes 1.37. A vCenter service restart or a host reboot makes the first
// attempts fail with connection refused or reset, and callers poll through that window.
const (
	sshDialInterval = 5 * time.Second
	sshDialTimeout  = 20 * time.Second
)

// SSH runs cmd on host and returns a result and an error that are safe to log.
//
// It dials host directly, as fssh.SSH did up to Kubernetes 1.37. From 1.38 fssh.SSH always tunnels
// through a bastion, taken from KUBE_SSH_BASTION or from a control-plane node of the cluster in the
// kubeconfig that has an external IP. The e2e suite reaches vCenter and ESXi hosts through local
// port forwards (127.0.0.1:<port>), which such a bastion cannot dial, so the framework helper
// fails with "no control-plane node with an external IP found". A bastion is still honoured when
// KUBE_SSH_BASTION is set.
//
// Only establishing the connection is retried, for up to sshDialTimeout and until ctx is done. A
// command that has started running is never run again.
//
// The raw command is never written to the result or to the returned error: fssh.LogResult and a %v
// of the result print Result.Cmd, and SSH errors quote the command, so a command that carries a
// password would otherwise reach the test output through either.
func SSH(ctx context.Context, cmd, host, provider string) (fssh.Result, error) {
	safeCmd := Cmd(cmd)
	result := fssh.Result{Host: host, Cmd: safeCmd}

	signer, err := fssh.GetSigner(provider)
	if err != nil {
		return result, fmt.Errorf("error getting signer for provider %s: %w", provider, err)
	}

	result.User = os.Getenv("KUBE_SSH_USER")
	if result.User == "" {
		result.User = os.Getenv("USER")
	}

	config := &ssh.ClientConfig{
		User:            result.User,
		Auth:            []ssh.AuthMethod{ssh.PublicKeys(signer)},
		HostKeyCallback: ssh.InsecureIgnoreHostKey(), // #nosec G106 -- test hosts have no known_hosts
		Timeout:         sshTimeout,
	}

	client, closers, err := dialWithRetry(ctx, config, host)
	defer closeAll(closers)
	if err != nil {
		return result, Error(err)
	}

	session, err := client.NewSession()
	if err != nil {
		return result, Error(fmt.Errorf("error creating session to %s@%s: %w", result.User, host, err))
	}
	defer session.Close()

	var stdout, stderr bytes.Buffer
	session.Stdout, session.Stderr = &stdout, &stderr
	runErr := session.Run(cmd)
	result.Stdout, result.Stderr = stdout.String(), stderr.String()

	if runErr != nil {
		var exitErr *ssh.ExitError
		if errors.As(runErr, &exitErr) && exitErr.ExitStatus() != 0 {
			// The command ran and failed; the SSH itself succeeded.
			result.Code = exitErr.ExitStatus()
			return result, nil
		}
		return result, Error(fmt.Errorf("failed running `%s` on %s@%s: %w", safeCmd, result.User, host, runErr))
	}
	return result, nil
}

// dialWithRetry calls dial until it succeeds, sshDialTimeout passes or ctx is done. Connections left
// over from a failed attempt are closed before the next one. On failure it returns the last dial error.
func dialWithRetry(ctx context.Context, config *ssh.ClientConfig, host string) (*ssh.Client, []io.Closer, error) {
	var (
		client  *ssh.Client
		closers []io.Closer
		lastErr error
	)
	err := wait.PollUntilContextTimeout(ctx, sshDialInterval, sshDialTimeout, true,
		func(context.Context) (bool, error) {
			c, cl, err := dial(config, host)
			if err != nil {
				closeAll(cl)
				lastErr = err
				return false, nil
			}
			client, closers = c, cl
			return true, nil
		})
	if err != nil {
		if lastErr != nil {
			return nil, nil, lastErr
		}
		return nil, nil, err
	}
	return client, closers, nil
}

// closeAll closes closers in reverse order, so a tunnelled client is closed before the bastion it runs over.
func closeAll(closers []io.Closer) {
	for i := len(closers) - 1; i >= 0; i-- {
		_ = closers[i].Close()
	}
}

// dial returns an SSH client for host, directly or through the bastion named by KUBE_SSH_BASTION.
// The returned closers must be closed by the caller, in reverse order, even when err is not nil.
func dial(config *ssh.ClientConfig, host string) (*ssh.Client, []io.Closer, error) {
	bastion := os.Getenv(sshBastionEnvKey)
	if bastion == "" {
		client, err := ssh.Dial("tcp", host, config)
		if err != nil {
			return nil, nil, fmt.Errorf("error getting SSH client to %s@%s: %w", config.User, host, err)
		}
		return client, []io.Closer{client}, nil
	}

	bastionClient, err := ssh.Dial("tcp", bastion, config)
	if err != nil {
		return nil, nil, fmt.Errorf("error getting SSH client to %s@%s: %w", config.User, bastion, err)
	}
	closers := []io.Closer{bastionClient}

	conn, err := bastionClient.Dial("tcp", host)
	if err != nil {
		return nil, closers, fmt.Errorf("error dialing %s from bastion: %w", host, err)
	}
	closers = append(closers, conn)

	ncc, chans, reqs, err := ssh.NewClientConn(conn, host, config)
	if err != nil {
		return nil, closers, fmt.Errorf("error creating forwarding connection %s from bastion: %w", host, err)
	}
	client := ssh.NewClient(ncc, chans, reqs)
	return client, append(closers, client), nil
}
