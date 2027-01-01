import type { ComponentProps } from "react";

const FORMATS = {
  /** "Nov 30, 2026" */
  short: { month: "short", day: "numeric", year: "numeric" },
  /** "November 30, 2026" */
  long: { month: "long", day: "numeric", year: "numeric" },
  /** "November 30" */
  day: { month: "long", day: "numeric" },
} satisfies Record<string, Intl.DateTimeFormatOptions>;

export function formatDate(date: Date, format: keyof typeof FORMATS): string {
  return date.toLocaleDateString("en-US", { ...FORMATS[format], timeZone: "UTC" });
}

type PostDateProps = Omit<ComponentProps<"time">, "dateTime"> & {
  date: Date;
  format: "short" | "long";
};

export default function PostDate({ date, format, ...props }: PostDateProps) {
  return (
    <time dateTime={date.toISOString()} {...props}>
      {formatDate(date, format)}
    </time>
  );
}
