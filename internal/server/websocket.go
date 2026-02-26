package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"time"

	"github.com/chainguard-dev/clog"
	"github.com/coder/websocket"
	"github.com/creack/pty"
)

type wsSize struct {
	Cols uint16 `json:"cols"`
	Rows uint16 `json:"rows"`
}

func (s *ExecServer) WebSocketHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		log := clog.FromContext(ctx)

		allowed := false
		s.used.Do(func() { allowed = true })
		if !allowed {
			http.Error(w, "instance already used", http.StatusServiceUnavailable)
			return
		}

		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{})
		if err != nil {
			log.Errorf("accepting websocket: %v", err)
			return
		}
		defer conn.CloseNow()

		// First message must be terminal size as text JSON.
		typ, data, err := conn.Read(ctx)
		if err != nil {
			log.Errorf("reading initial size: %v", err)
			return
		}
		if typ != websocket.MessageText {
			conn.Close(websocket.StatusProtocolError, "first message must be text JSON with terminal size")
			return
		}
		var size wsSize
		if err := json.Unmarshal(data, &size); err != nil {
			conn.Close(websocket.StatusProtocolError, "invalid size JSON")
			return
		}
		if size.Cols == 0 {
			size.Cols = 80
		}
		if size.Rows == 0 {
			size.Rows = 24
		}

		cmd := exec.CommandContext(ctx, "bash", "-i")
		cmd.Env = os.Environ()
		cmd.Env = append(cmd.Env, "TERM=xterm-256color")
		cmd.Env = append(cmd.Env, `PS1=\[\033[01;32m\]crush\[\033[00m\]:\[\033[01;34m\]\w\[\033[00m\] $(/ko-app/server remaining)\$ `)

		if s := os.Getenv("CLOUD_RUN_TIMEOUT_SECONDS"); s != "" {
			if secs, err := strconv.Atoi(s); err == nil {
				deadline := time.Now().Add(time.Duration(secs) * time.Second)
				cmd.Env = append(cmd.Env, fmt.Sprintf("CRUSH_DEADLINE=%d", deadline.Unix()))
			}
		}

		ptmx, err := pty.StartWithSize(cmd, &pty.Winsize{
			Rows: size.Rows,
			Cols: size.Cols,
		})
		if err != nil {
			log.Errorf("starting pty: %v", err)
			conn.Close(websocket.StatusInternalError, "failed to start shell")
			return
		}
		defer ptmx.Close()

		if err := configurePTY(ptmx); err != nil {
			log.Warnf("configuring pty: %v", err)
		}

		// PTY output → WebSocket (binary).
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 32*1024)
			for {
				n, err := ptmx.Read(buf)
				if n > 0 {
					if werr := conn.Write(ctx, websocket.MessageBinary, buf[:n]); werr != nil {
						return
					}
				}
				if err != nil {
					return
				}
			}
		}()

		// WebSocket → PTY stdin / resize.
		go func() {
			for {
				typ, data, err := conn.Read(ctx)
				if err != nil {
					return
				}
				switch typ {
				case websocket.MessageBinary:
					if _, err := ptmx.Write(data); err != nil {
						return
					}
				case websocket.MessageText:
					var rs wsSize
					if err := json.Unmarshal(data, &rs); err == nil && rs.Cols > 0 && rs.Rows > 0 {
						if err := pty.Setsize(ptmx, &pty.Winsize{
							Rows: rs.Rows,
							Cols: rs.Cols,
						}); err != nil {
							log.Warnf("resizing pty: %v", err)
						}
					}
				}
			}
		}()

		wg.Wait()
		_ = cmd.Wait()
		conn.Close(websocket.StatusNormalClosure, "shell exited")

		go s.shutdown()
	}
}
