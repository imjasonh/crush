package server

import (
	"os"

	"golang.org/x/sys/unix"
)

// configurePTY sets the PTY to raw input mode while keeping output
// processing enabled. This disables echo and canonical mode (letting
// readline handle them) but preserves OPOST/ONLCR so that \n in
// command output is converted to \r\n for proper display.
func configurePTY(ptmx *os.File) error {
	fd := int(ptmx.Fd())
	t, err := unix.IoctlGetTermios(fd, ioctlGetTermios)
	if err != nil {
		return err
	}

	// Raw input: disable line discipline input processing.
	// Keep ICRNL so \r from the client becomes \n for bash.
	t.Iflag &^= unix.IGNBRK | unix.BRKINT | unix.PARMRK | unix.ISTRIP | unix.INLCR | unix.IGNCR | unix.IXON

	// Keep Oflag untouched: OPOST and ONLCR remain on so \n → \r\n.

	// Disable echo, canonical mode, signals, extended input processing.
	// Readline (or the shell) handles all of these.
	t.Lflag &^= unix.ECHO | unix.ECHONL | unix.ICANON | unix.ISIG | unix.IEXTEN

	t.Cflag &^= unix.CSIZE | unix.PARENB
	t.Cflag |= unix.CS8

	t.Cc[unix.VMIN] = 1
	t.Cc[unix.VTIME] = 0

	return unix.IoctlSetTermios(fd, ioctlSetTermios, t)
}
