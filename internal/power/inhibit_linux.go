//go:build linux

package power

import (
	"context"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/godbus/dbus/v5"
)

const (
	// GSM_INHIBITOR_FLAG_SUSPEND (4): block automatic/manual suspend while
	// still allowing the display to blank/power off normally.
	gnomeInhibitSuspend uint32 = 4

	dbusInhibitTimeout = 1 * time.Second
)

// SleepInhibitor prevents the host OS from auto-suspending while active audio
// streaming is in progress. Calling Release (or exiting the process) drops the
// lock immediately so normal power management resumes.
type SleepInhibitor struct {
	once sync.Once

	sessionConn *dbus.Conn
	gnomeCookie uint32
	hasGnome    bool
	fdoCookie   uint32
	hasFDO      bool

	hasLogindFD bool
	logindFD    int
}

// Acquire requests a suspend inhibitor via the active desktop session manager
// (GNOME SessionManager or freedesktop PowerManagement) and/or systemd-logind.
// It never fails fatally; if no inhibitor backend is available, Release is a
// safe no-op.
func Acquire(appName, reason string) *SleepInhibitor {
	inh := &SleepInhibitor{logindFD: -1}
	var backends []string

	// 1. Desktop session bus inhibitors (work reliably even when launched via
	// SSH with DBUS_SESSION_BUS_ADDRESS pointing at the graphical session).
	if conn, err := dbus.ConnectSessionBus(); err == nil {
		var cookie uint32
		gnomeObj := conn.Object("org.gnome.SessionManager", "/org/gnome/SessionManager")
		gCtx, gCancel := context.WithTimeout(context.Background(), dbusInhibitTimeout)
		err := gnomeObj.CallWithContext(gCtx, "org.gnome.SessionManager.Inhibit", 0, appName, uint32(0), reason, gnomeInhibitSuspend).Store(&cookie)
		gCancel()
		if err == nil {
			inh.sessionConn = conn
			inh.gnomeCookie = cookie
			inh.hasGnome = true
			backends = append(backends, "GNOME SessionManager")
		} else {
			fdoObj := conn.Object("org.freedesktop.PowerManagement.Inhibit", "/org/freedesktop/PowerManagement/Inhibit")
			fCtx, fCancel := context.WithTimeout(context.Background(), dbusInhibitTimeout)
			err = fdoObj.CallWithContext(fCtx, "org.freedesktop.PowerManagement.Inhibit.Inhibit", 0, appName, reason).Store(&cookie)
			fCancel()
			if err == nil {
				inh.sessionConn = conn
				inh.fdoCookie = cookie
				inh.hasFDO = true
				backends = append(backends, "freedesktop PowerManagement")
			} else {
				_ = conn.Close()
			}
		}
	}

	// 2. systemd-logind sleep lock (works on headless/Wayland compositors and
	// local sessions; may be denied by polkit in non-seat SSH sessions).
	if sysConn, err := dbus.ConnectSystemBus(); err == nil {
		var fd dbus.UnixFD
		loginObj := sysConn.Object("org.freedesktop.login1", "/org/freedesktop/login1")
		lCtx, lCancel := context.WithTimeout(context.Background(), dbusInhibitTimeout)
		err := loginObj.CallWithContext(lCtx, "org.freedesktop.login1.Manager.Inhibit", 0, "sleep", appName, reason, "block").Store(&fd)
		lCancel()
		if err == nil {
			inh.logindFD = int(fd)
			inh.hasLogindFD = true
			backends = append(backends, "systemd-logind")
		}
		_ = sysConn.Close()
	}

	if len(backends) > 0 {
		log.Printf("Sleep inhibitor active (%s)", strings.Join(backends, ", "))
	} else {
		log.Printf("Warning: could not acquire sleep inhibitor; host may auto-suspend while streaming")
	}
	return inh
}

// Release drops any held suspend inhibitors. Safe to call multiple times or on
// a nil or zero-value receiver.
func (s *SleepInhibitor) Release() {
	if s == nil {
		return
	}
	s.once.Do(func() {
		released := false
		if s.sessionConn != nil {
			if s.hasGnome {
				obj := s.sessionConn.Object("org.gnome.SessionManager", "/org/gnome/SessionManager")
				ctx, cancel := context.WithTimeout(context.Background(), dbusInhibitTimeout)
				_ = obj.CallWithContext(ctx, "org.gnome.SessionManager.Uninhibit", 0, s.gnomeCookie).Err
				cancel()
				released = true
			}
			if s.hasFDO {
				obj := s.sessionConn.Object("org.freedesktop.PowerManagement.Inhibit", "/org/freedesktop/PowerManagement/Inhibit")
				ctx, cancel := context.WithTimeout(context.Background(), dbusInhibitTimeout)
				_ = obj.CallWithContext(ctx, "org.freedesktop.PowerManagement.Inhibit.UnInhibit", 0, s.fdoCookie).Err
				cancel()
				released = true
			}
			_ = s.sessionConn.Close()
			s.sessionConn = nil
		}
		if s.hasLogindFD && s.logindFD >= 0 {
			f := os.NewFile(uintptr(s.logindFD), "logind-inhibit")
			if f != nil {
				_ = f.Close()
			}
			s.logindFD = -1
			s.hasLogindFD = false
			released = true
		}
		if released {
			log.Printf("Sleep inhibitor released")
		}
	})
}
