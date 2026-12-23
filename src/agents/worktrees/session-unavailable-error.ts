import { truncateWithMarker } from "@openclaw/normalization-core/utf16-slice";
import { SessionWorkStartInvalidatedError } from "../../config/sessions/work-start-error.js";
import { formatRunFailurePresentationText } from "../../shared/run-failure-notice.js";

export const SESSION_WORKTREE_RECOVERY = {
  "restore-required": {
    title: "This session's worktree was removed.",
    description:
      "The session creator or an admin can choose Restore workspace, or Restore fresh checkout if there's no snapshot. You can also start a new session.",
  },
  unavailable: {
    title: "This session's worktree was removed.",
    description:
      "OpenClaw can't restore it automatically. Ask an admin to recover the original workspace, or start a new session.",
  },
  "storage-unavailable": {
    title: "This session's worktree storage is temporarily unavailable.",
    description:
      "Reconnect or mount the original storage, then retry. The registered checkout is retained.",
  },
};

export class SessionWorktreeUnavailableError extends SessionWorkStartInvalidatedError {
  constructor(
    readonly reason: keyof typeof SESSION_WORKTREE_RECOVERY,
    label?: string,
  ) {
    const session = label
      ? `Session "${truncateWithMarker(label, 40, { marker: "…", reserve: 1, trimEnd: true })}": its`
      : "This session's";
    const problem =
      reason === "storage-unavailable" ? "storage is temporarily unavailable" : "was removed";
    const guidance =
      reason === "restore-required"
        ? `Agents can't restore it. Its creator or an admin can open ${label ? "that" : "this"} session and choose Restore workspace (admins: Settings > Worktrees), or start a new session.`
        : SESSION_WORKTREE_RECOVERY[reason].description;
    super(`${session} worktree ${problem}. ${guidance}`);
  }

  get notice() {
    return formatRunFailurePresentationText(SESSION_WORKTREE_RECOVERY[this.reason]);
  }
}
