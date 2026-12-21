package sshserver

import (
	"crypto/ed25519"
	"crypto/rand"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pkg/sftp"
	gossh "golang.org/x/crypto/ssh"
)

func TestBuiltinSSHDirectTCPIPAndSFTP(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate ed25519 key: %v", err)
	}
	signer, err := gossh.NewSignerFromKey(priv)
	if err != nil {
		t.Fatalf("new signer: %v", err)
	}
	pubLine := string(gossh.MarshalAuthorizedKey(signer.PublicKey()))

	handler := NewBuiltinSSHHandler([]string{pubLine}, nil)
	sshLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen ssh: %v", err)
	}
	defer sshLn.Close()
	go func() {
		for {
			c, err := sshLn.Accept()
			if err != nil {
				return
			}
			go handler(c)
		}
	}()

	sshClient, err := gossh.Dial("tcp", sshLn.Addr().String(), &gossh.ClientConfig{
		User:            "testuser",
		Auth:            []gossh.AuthMethod{gossh.PublicKeys(signer)},
		HostKeyCallback: gossh.InsecureIgnoreHostKey(),
		Timeout:         5 * time.Second,
	})
	if err != nil {
		t.Fatalf("ssh dial builtin server: %v", err)
	}
	defer sshClient.Close()

	// 1. Non-interactive command execution (used by VS Code bootstrap script)
	sess, err := sshClient.NewSession()
	if err != nil {
		t.Fatalf("new session: %v", err)
	}
	out, err := sess.CombinedOutput("echo vscode-ready")
	_ = sess.Close()
	if err != nil {
		t.Fatalf("exec command failed: %v (output: %s)", err, string(out))
	}
	if strings.TrimSpace(string(out)) != "vscode-ready" {
		t.Fatalf("unexpected exec output: %q", string(out))
	}

	// 2. Local TCP port forwarding ("direct-tcpip") required by VS Code Remote - SSH
	echoLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen echo target: %v", err)
	}
	defer echoLn.Close()
	go func() {
		c, err := echoLn.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		_, _ = io.Copy(c, c)
	}()

	tunConn, err := sshClient.Dial("tcp", echoLn.Addr().String())
	if err != nil {
		t.Fatalf("direct-tcpip dial through builtin SSH failed: %v", err)
	}
	defer tunConn.Close()
	msg := "hello-vscode-tunnel"
	if _, err := io.WriteString(tunConn, msg); err != nil {
		t.Fatalf("write tunnel: %v", err)
	}
	buf := make([]byte, len(msg))
	if _, err := io.ReadFull(tunConn, buf); err != nil {
		t.Fatalf("read tunnel: %v", err)
	}
	if string(buf) != msg {
		t.Fatalf("tunnel echo mismatch: got %q, want %q", string(buf), msg)
	}

	// 3. SFTP subsystem required by VS Code Remote file operations
	sftpClient, err := sftp.NewClient(sshClient)
	if err != nil {
		t.Fatalf("start sftp client over builtin SSH: %v", err)
	}
	defer sftpClient.Close()

	tmpFile := filepath.Join(t.TempDir(), "sftp_check.txt")
	f, err := sftpClient.Create(tmpFile)
	if err != nil {
		t.Fatalf("sftp create file: %v", err)
	}
	if _, err := f.Write([]byte("sftp-ok")); err != nil {
		t.Fatalf("sftp write: %v", err)
	}
	_ = f.Close()

	gotBytes, err := os.ReadFile(tmpFile)
	if err != nil || string(gotBytes) != "sftp-ok" {
		t.Fatalf("sftp file content mismatch: %v, %q", err, string(gotBytes))
	}
}
