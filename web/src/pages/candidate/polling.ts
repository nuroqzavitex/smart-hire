/** Poll period and cap for async candidate-side work (CV parsing, matching, application scoring) that may finish without a realtime event. */
export const CV_POLL_MS = 5000
export const CV_POLL_MAX_MS = 2 * 60 * 1000
