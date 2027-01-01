"use client";

import {
  useEffect,
  useLayoutEffect,
  useRef,
  useState,
  type ElementType,
  type ReactNode,
} from "react";

// Port of Docusaurus theme-common's Collapsible (MIT, Copyright (c) Facebook,
// Inc. and its affiliates): animates height open and closed with a duration
// that grows with the content height, and renders lazily on first open.

const useIsomorphicLayoutEffect = typeof window !== "undefined" ? useLayoutEffect : useEffect;

const COLLAPSED = { display: "none", overflow: "hidden", height: "0px" };
const EXPANDED = { display: "block", overflow: "visible", height: "auto" };

function applyCollapsedStyle(el: HTMLElement, collapsed: boolean) {
  const s = collapsed ? COLLAPSED : EXPANDED;
  el.style.display = s.display;
  el.style.overflow = s.overflow;
  el.style.height = s.height;
}

function prefersReducedMotion(): boolean {
  return window.matchMedia("(prefers-reduced-motion: reduce)").matches;
}

function autoHeightDuration(height: number): number {
  if (prefersReducedMotion()) return 1;
  const constant = height / 36;
  return Math.round((4 + 15 * constant ** 0.25 + constant / 5) * 10);
}

type Props = {
  as?: ElementType;
  collapsed: boolean;
  className?: string;
  children: ReactNode;
  lazy?: boolean;
  onCollapseTransitionEnd?: (collapsed: boolean) => void;
};

function CollapsibleBase({
  as: As = "div",
  collapsed,
  className,
  children,
  onCollapseTransitionEnd,
}: Omit<Props, "lazy">) {
  const ref = useRef<HTMLElement>(null);
  const mounted = useRef(false);
  useEffect(() => {
    const el = ref.current;
    if (!el) return undefined;
    const applyTransition = () => {
      const height = el.scrollHeight;
      el.style.transition = `height ${autoHeightDuration(height)}ms ease-in-out`;
      el.style.height = `${height}px`;
    };
    if (!mounted.current) {
      applyCollapsedStyle(el, collapsed);
      mounted.current = true;
      return undefined;
    }
    el.style.willChange = "height";
    const frame = requestAnimationFrame(() => {
      if (collapsed) {
        applyTransition();
        requestAnimationFrame(() => {
          el.style.height = COLLAPSED.height;
          el.style.overflow = COLLAPSED.overflow;
        });
      } else {
        el.style.display = "block";
        requestAnimationFrame(() => applyTransition());
      }
    });
    return () => cancelAnimationFrame(frame);
  }, [collapsed]);
  return (
    <As
      ref={ref}
      className={className}
      onTransitionEnd={(e: TransitionEvent) => {
        if (e.propertyName !== "height" || !ref.current) return;
        applyCollapsedStyle(ref.current, collapsed);
        onCollapseTransitionEnd?.(collapsed);
      }}
    >
      {children}
    </As>
  );
}

function CollapsibleLazy({ collapsed, ...props }: Omit<Props, "lazy">) {
  const [mounted, setMounted] = useState(!collapsed);
  const [lazyCollapsed, setLazyCollapsed] = useState(collapsed);
  useIsomorphicLayoutEffect(() => {
    if (!collapsed) setMounted(true);
  }, [collapsed]);
  useIsomorphicLayoutEffect(() => {
    if (mounted) setLazyCollapsed(collapsed);
  }, [mounted, collapsed]);
  return mounted ? <CollapsibleBase {...props} collapsed={lazyCollapsed} /> : null;
}

export default function Collapsible({ lazy, ...props }: Props) {
  return lazy ? <CollapsibleLazy {...props} /> : <CollapsibleBase {...props} />;
}
