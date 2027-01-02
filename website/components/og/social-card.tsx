import { CARD_SIZE, type Card } from "@/lib/og/cards";

const COLOR = {
  background: "#000000",
  panel: "#0b0a10",
  border: "#2f2b3d",
  text: "#fafafa",
  muted: "#a1a1aa",
  violet: "#8b5cf6",
  violetSoft: "#b794f6",
  orange: "#ff7619",
  quiet: "#4a4460",
};

/**
 * The panel is wider than the text in it: a centered square crop cuts the panel's sides but
 * leaves the text whole, with a margin.
 */
const PANEL = { left: 250, top: 72, width: 700, height: 486, padding: 60 };
const TEXT_WIDTH = PANEL.width - 2 * PANEL.padding;

const MIDDLE = CARD_SIZE.height / 2;
const PANEL_RIGHT = PANEL.left + PANEL.width;
const LINE_END = 1036;
const ENGINES = [
  { name: "Trino", y: 115 },
  { name: "DuckDB", y: 215 },
  { name: "StarRocks", y: 315 },
  { name: "ClickHouse", y: 415 },
  { name: "Snowflake", y: 515 },
];
/** The engine this query is routed to. */
const ROUTED = 1;

/** One line in, one line out to each engine, with the route a query takes in orange. */
function Routes() {
  const bend = (PANEL_RIGHT + LINE_END) / 2;
  const line = (y: number) =>
    `M${PANEL_RIGHT} ${MIDDLE} C${bend} ${MIDDLE} ${bend} ${y} ${LINE_END} ${y}`;
  const isRouted = (i: number) => i === ROUTED;
  return (
    <svg
      width={CARD_SIZE.width}
      height={CARD_SIZE.height}
      viewBox={`0 0 ${CARD_SIZE.width} ${CARD_SIZE.height}`}
      fill="none"
      style={{ position: "absolute", left: 0, top: 0 }}
    >
      <path d={`M0 ${MIDDLE} H${PANEL.left}`} stroke={COLOR.violet} strokeWidth={4} />
      {ENGINES.map(({ name, y }, i) =>
        isRouted(i) ? null : <path key={name} d={line(y)} stroke={COLOR.quiet} strokeWidth={3} />
      )}
      <path d={line(ENGINES[ROUTED].y)} stroke={COLOR.orange} strokeWidth={4} />
      {ENGINES.map(({ name, y }, i) => (
        <circle
          key={name}
          cx={LINE_END}
          cy={y}
          r={isRouted(i) ? 10 : 8}
          fill={isRouted(i) ? COLOR.orange : COLOR.background}
          stroke={isRouted(i) ? COLOR.orange : COLOR.quiet}
          strokeWidth={3}
        />
      ))}
    </svg>
  );
}

/** The largest size at which the longest word fits and the title keeps to a few lines. */
function titleSize(title: string): number {
  const longestWord = Math.max(...title.split(" ").map((word) => word.length));
  const size = title.length <= 16 ? 88 : title.length <= 26 ? 76 : title.length <= 40 ? 66 : 58;
  return Math.min(size, Math.floor(TEXT_WIDTH / (longestWord * 0.6)));
}

/**
 * Keeps hyphenated words whole, "&" and dashes at the end of a line rather than the start,
 * and sets apostrophes as curly ones.
 */
function typeset(title: string): string {
  return title
    .replace(/(?<=\w)-(?=\w)/g, "\u2011")
    .replace(/ (?=[&—] )/g, "\u00a0")
    .replace(/(?<=\w)'/g, "\u2019");
}

export default function SocialCard({ label, title, showEngines }: Card) {
  return (
    <div
      style={{
        display: "flex",
        width: "100%",
        height: "100%",
        backgroundColor: COLOR.background,
        color: COLOR.text,
        fontFamily: "Inter",
        fontWeight: 500,
      }}
    >
      <Routes />
      {showEngines &&
        ENGINES.map(({ name, y }, i) => (
          <div
            key={name}
            style={{
              position: "absolute",
              left: LINE_END + 22,
              top: y - 14,
              fontSize: 20,
              lineHeight: "28px",
              color: i === ROUTED ? COLOR.text : COLOR.muted,
            }}
          >
            {name}
          </div>
        ))}
      <div
        style={{
          position: "absolute",
          left: PANEL.left,
          top: PANEL.top,
          width: PANEL.width,
          height: PANEL.height,
          padding: `44px ${PANEL.padding - 2}px`,
          display: "flex",
          flexDirection: "column",
          justifyContent: "space-between",
          backgroundColor: COLOR.panel,
          border: `2px solid ${COLOR.border}`,
          borderRadius: 24,
        }}
      >
        <div style={{ fontSize: 28, lineHeight: 1.2, color: COLOR.violetSoft }}>{label}</div>
        <div
          style={{
            fontFamily: "Manrope",
            fontWeight: 700,
            fontSize: titleSize(title),
            lineHeight: 1.12,
            letterSpacing: "-0.03em",
            textWrap: "balance",
          }}
        >
          {typeset(title)}
        </div>
        <div
          style={{
            display: "flex",
            alignItems: "baseline",
            justifyContent: "space-between",
            fontSize: 26,
            color: COLOR.muted,
          }}
        >
          <div
            style={{
              display: "flex",
              fontFamily: "Manrope",
              fontWeight: 700,
              fontSize: 34,
              letterSpacing: "-0.03em",
              color: COLOR.text,
            }}
          >
            Query<span style={{ color: COLOR.orange }}>Flux</span>
          </div>
          {/* Raised to share the baseline of the larger wordmark. */}
          <div style={{ position: "relative", top: -3 }}>queryflux.dev</div>
        </div>
      </div>
    </div>
  );
}
