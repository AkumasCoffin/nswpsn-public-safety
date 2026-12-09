// Package selfdisable turns off the nswpsn-node systemd service from inside
// the agent process. Used when the backend says the node row no longer exists
// (X-Node-Reason: unknown) or the owner's contributor role was revoked
// (X-Node-Reason: role_lost): both are permanent conditions, and silent
// retry-forever was stranding agents invisibly for days. After this runs the
// operator re-runs the installer to re-enrol; the installer's `systemctl
// enable --now nswpsn-node` brings the unit back unconditionally.
//
// We intentionally leave /etc/nswpsn-node/agent.yaml and /var/lib/nswpsn-node/
// in place: the installer overwrites them cleanly, and keeping them lets an
// operator inspect the last config and the queue state if something is off.
package selfdisable

import (
	"context"
	"log"
	"os"
	"os/exec"
	"runtime"
	"time"
)

// ServiceName is the systemd unit (one unit for all three agent kinds).
const ServiceName = "nswpsn-node"

// Run logs the reason, runs `systemctl disable --now nswpsn-node`, and exits
// the process. If systemctl is missing or fails (non-systemd host, missing
// privilege, ...) the agent still exits so it stops hammering the backend —
// the operator sees the exit in logs and re-runs the installer regardless.
func Run(reason string) {
	log.Printf("selfdisable: backend says this node is permanent-refused (reason=%q); disabling %s and exiting. Re-run the installer from staff → Nodes to re-enrol.", reason, ServiceName)
	if runtime.GOOS != "linux" {
		log.Printf("selfdisable: GOOS=%s, not running systemctl; exiting only", runtime.GOOS)
		os.Exit(0)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "systemctl", "disable", "--now", ServiceName)
	if out, err := cmd.CombinedOutput(); err != nil {
		log.Printf("selfdisable: systemctl disable --now %s failed: %v: %s", ServiceName, err, string(out))
	} else {
		log.Printf("selfdisable: systemctl disable --now %s succeeded", ServiceName)
	}
	os.Exit(0)
}
