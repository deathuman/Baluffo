import { cancelPausedPoll } from "../../../../frontend/admin/app/poll-pause.js";

export function stopAdminOpsPolling(state) {
  cancelPausedPoll(state, "opsHealthPollTimer");
  cancelPausedPoll(state, "pipelineStatusPollTimer");
}
