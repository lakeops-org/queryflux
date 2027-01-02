import clsx from "clsx";
import type { ComponentProps } from "react";
import styles from "./list.module.css";

/** Bulleted list; a task list shows its checkboxes instead of bullets. */
export default function List({ className, ...props }: ComponentProps<"ul">) {
  const isTaskList = className?.includes("contains-task-list");
  return <ul className={clsx(className, isTaskList && styles.taskList) || undefined} {...props} />;
}
