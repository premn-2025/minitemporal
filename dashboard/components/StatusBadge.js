const TONE = {
  RUNNING: ["info", true],
  COMPLETED: ["good", false],
  FAILED: ["critical", false],
  DEAD: ["critical", false],
  CANCELLED: ["neutral", false],
  SCHEDULED: ["neutral", false],
};

export const STATUS_COLOR = {
  info: "var(--info)",
  good: "var(--good)",
  critical: "var(--critical)",
  neutral: "var(--neutral)",
};

export function toneOf(status) {
  return (TONE[status] || ["neutral"])[0];
}

/** A status is always shown as colored dot + text, so color never carries meaning alone. */
export default function StatusBadge({ status }) {
  const [tone, pulse] = TONE[status] || ["neutral", false];
  return (
    <span className="badge">
      <span className={`dot ${tone}${pulse ? " pulse" : ""}`} aria-hidden="true" />
      {status}
    </span>
  );
}
