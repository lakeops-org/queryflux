"use client";

import clsx from "clsx";
import { usePathname } from "next/navigation";
import { useCallback, useEffect, useRef, useState, type MouseEvent } from "react";
import { useBackToClose } from "@/components/layout/browser-history";
import Link from "@/components/link";
import { GITHUB_TREE_URL } from "@/lib/site";
import { isPathActive, pagePath } from "@/lib/routes";
import NavbarLogo from "./logo";
import SearchBar from "./search-bar";
import Collapsible from "./collapsible";
import {
  savePreferredVersion,
  useDisplayedVersion,
  useDocsNav,
  versionTargetPath,
} from "./docs-nav-context";

// From this width up the navbar shows its items; below it they move to the drawer.
// Keep in sync with the 996px/997px media queries in styles/.
const DESKTOP_MIN_WIDTH = 997;

type WindowSize = "ssr" | "desktop" | "mobile";

function useWindowSize(): WindowSize {
  const [size, setSize] = useState<WindowSize>("ssr");
  useEffect(() => {
    const update = () => setSize(window.innerWidth >= DESKTOP_MIN_WIDTH ? "desktop" : "mobile");
    update();
    window.addEventListener("resize", update);
    return () => window.removeEventListener("resize", update);
  }, []);
  return size;
}

function GitHubIcon({ size }: { size: number }) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 98 96"
      xmlns="http://www.w3.org/2000/svg"
      aria-hidden="true"
    >
      <path
        fill="currentColor"
        fillRule="evenodd"
        clipRule="evenodd"
        d="M48.854 0C21.839 0 0 22 0 49.217c0 21.756 13.993 40.172 33.405 46.69 2.427.49 3.316-1.059 3.316-2.362 0-1.141-.08-5.052-.08-9.127-13.59 2.934-16.42-5.867-16.42-5.867-2.184-5.704-5.42-7.17-5.42-7.17-4.448-3.015.324-3.015.324-3.015 4.934.326 7.523 5.052 7.523 5.052 4.367 7.496 11.404 5.378 14.235 4.074.404-3.178 1.699-5.378 3.074-6.6-10.839-1.195-22.179-5.378-22.179-24.057 0-5.378 1.939-9.778 5.014-13.173-.503-1.196-2.184-6.02.478-12.518 0 0 4.075-1.302 13.406 4.994 4.002-1.079 8.29-1.619 12.548-1.619 4.259 0 8.546.54 12.548 1.619 9.318-6.296 13.393-4.994 13.393-4.994 2.662 6.498 1.003 11.322.478 12.518 3.08 3.395 5.014 7.795 5.014 13.173 0 18.795-11.354 22.848-22.194 24.043 1.741 1.508 3.302 4.407 3.302 8.927 0 6.434-.057 11.621-.057 13.173 0 1.304.869 2.852 3.316 2.367 19.394-6.518 33.382-24.934 33.382-46.69C97.708 22 75.788 0 48.854 0z"
      />
    </svg>
  );
}

function MenuIcon() {
  return (
    <svg width="30" height="30" viewBox="0 0 30 30" aria-hidden="true">
      <path
        stroke="currentColor"
        strokeLinecap="round"
        strokeMiterlimit="10"
        strokeWidth="2"
        d="M4 7h22M4 15h22M4 23h22"
      />
    </svg>
  );
}

function CloseIcon() {
  return (
    <svg viewBox="0 0 15 15" width="21" height="21">
      <g stroke="var(--ui-color-emphasis-600)" strokeWidth="1.2">
        <path d="M.75.75l13.5 13.5M14.25.75L.75 14.25" />
      </g>
    </svg>
  );
}

type NavItem = {
  label: string;
  to: string;
  className?: string;
  /** Overrides path matching (the Docs item is active on docs that are in a sidebar). */
  active?: boolean;
};

/** Navbar link that marks the current section with a class and aria-current. */
function NavLink({
  item,
  pathname,
  className,
  activeClassName,
  onClick,
}: {
  item: NavItem;
  pathname: string;
  className: string;
  activeClassName: string;
  onClick?: () => void;
}) {
  const active = item.active ?? isPathActive(pathname, item.to);
  return (
    <Link
      {...(active ? { "aria-current": "page" as const } : {})}
      className={clsx(className, item.className, active && activeClassName)}
      to={item.to}
      onClick={onClick}
    >
      {item.label}
    </Link>
  );
}

function VersionDropdownDesktop() {
  const { versions, activeDoc } = useDocsNav();
  const displayed = useDisplayedVersion();
  const ref = useRef<HTMLDivElement>(null);
  const [show, setShow] = useState(false);
  useEffect(() => {
    const onOutside = (event: Event) => {
      if (!ref.current || ref.current.contains(event.target as Node)) return;
      setShow(false);
    };
    document.addEventListener("mousedown", onOutside);
    document.addEventListener("touchstart", onOutside);
    document.addEventListener("focusin", onOutside);
    return () => {
      document.removeEventListener("mousedown", onOutside);
      document.removeEventListener("touchstart", onOutside);
      document.removeEventListener("focusin", onOutside);
    };
  }, []);
  return (
    <div
      ref={ref}
      className={clsx("navbar__item", "dropdown", "dropdown--hoverable", show && "dropdown--show")}
    >
      <Link
        className={clsx("navbar__link navbar-item-collapse-mobile", activeDoc && "active")}
        aria-current={activeDoc ? "page" : undefined}
        aria-haspopup="true"
        aria-expanded={show}
        role="button"
        to={versionTargetPath(displayed, activeDoc)}
        onKeyDown={(e) => {
          if (e.key === "Enter" || e.key === " ") {
            e.preventDefault();
            setShow((s) => !s);
          }
        }}
      >
        {displayed.label}
      </Link>
      <ul className="dropdown__menu">
        {versions.map((v) => {
          const active = activeDoc?.versionName === v.name;
          return (
            <li key={v.name}>
              <Link
                {...(active ? { "aria-current": "page" as const } : {})}
                className={clsx("dropdown__link", active && "dropdown__link--active")}
                to={versionTargetPath(v, activeDoc)}
                onClick={() => savePreferredVersion(v.name)}
              >
                {v.label}
              </Link>
            </li>
          );
        })}
      </ul>
    </div>
  );
}

function VersionDropdownMobile({ onNavigate }: { onNavigate: () => void }) {
  const { versions, activeDoc } = useDocsNav();
  const containsActive = Boolean(activeDoc);
  const [collapsed, setCollapsed] = useState(!containsActive);
  // Expands when the current page becomes one of its items.
  const [prevContainsActive, setPrevContainsActive] = useState(containsActive);
  if (containsActive !== prevContainsActive) {
    setPrevContainsActive(containsActive);
    if (containsActive) setCollapsed(false);
  }
  const toggle = () => setCollapsed((c) => !c);
  return (
    <li className={clsx("menu__list-item", collapsed && "menu__list-item--collapsed")}>
      <div className="menu__list-item-collapsible">
        <a
          href="#"
          role="button"
          className="dropdown-navbar-item-mobile menu__link menu__link--sublist navbar-item-collapse-mobile"
          onClick={(e: MouseEvent) => {
            e.preventDefault();
            toggle();
          }}
        >
          Versions
        </a>
        <button
          aria-label={collapsed ? "Expand the dropdown" : "Collapse the dropdown"}
          aria-expanded={!collapsed}
          type="button"
          className="clean-btn menu__caret"
          onClick={(e) => {
            e.preventDefault();
            toggle();
          }}
        />
      </div>
      <Collapsible lazy as="ul" className="menu__list" collapsed={collapsed}>
        {versions.map((v) => {
          const active = activeDoc?.versionName === v.name;
          return (
            <li key={v.name} className="menu__list-item">
              <Link
                {...(active ? { "aria-current": "page" as const } : {})}
                className={clsx("menu__link", active && "menu__link--active")}
                to={versionTargetPath(v, activeDoc)}
                onClick={() => {
                  savePreferredVersion(v.name);
                  onNavigate();
                }}
              >
                {v.label}
              </Link>
            </li>
          );
        })}
      </Collapsible>
    </li>
  );
}

export default function Navbar() {
  const pathname = pagePath(usePathname());
  const { activeDoc, renderMobileMenu } = useDocsNav();
  const displayed = useDisplayedVersion();
  const windowSize = useWindowSize();
  const [shown, setShown] = useState(false);
  const toggleRef = useRef<HTMLButtonElement>(null);
  const toggle = useCallback(() => setShown((s) => !s), []);

  // The drawer only exists on mobile widths and closes when
  // the window grows to desktop or a client-side navigation changes the page.
  const [seen, setSeen] = useState({ pathname, windowSize });
  if (seen.pathname !== pathname || seen.windowSize !== windowSize) {
    setSeen({ pathname, windowSize });
    if (seen.pathname !== pathname || windowSize === "desktop") setShown(false);
  }
  // On docs pages the drawer opens on the docs menu; "Back to main menu" lasts until it closes.
  const [wentBack, setWentBack] = useState(false);
  if (wentBack && !shown) setWentBack(false);
  const showDocsMenu = Boolean(renderMobileMenu) && !wentBack;
  // Lock page scroll while the drawer is open.
  const drawerRendered = windowSize === "mobile";
  useEffect(() => {
    if (!drawerRendered) return undefined;
    document.body.style.overflow = shown ? "hidden" : "visible";
    return () => {
      document.body.style.overflow = "visible";
    };
  }, [drawerRendered, shown]);
  // Closing the drawer returns focus to the button that opened it.
  const close = useCallback(() => {
    setShown(false);
    toggleRef.current?.focus();
  }, []);
  useEffect(() => {
    if (!shown) return undefined;
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") close();
    };
    document.addEventListener("keydown", onKeyDown);
    return () => document.removeEventListener("keydown", onKeyDown);
  }, [shown, close]);
  useBackToClose(
    shown,
    useCallback(() => setShown(false), [])
  );

  const items: NavItem[] = [
    {
      label: "Docs",
      to: displayed.mainDocPath,
      className: "navbar-item-docs-mobile",
      active: activeDoc?.inSidebar ?? false,
    },
    { label: "Blog", to: "/blog" },
    { label: "Community", to: "/community" },
  ];

  return (
    <nav
      aria-label="Main"
      className={clsx("layout-navbar navbar navbar--fixed-top", shown && "navbar-sidebar--show")}
    >
      <div className="navbar__inner">
        <div className="layout-navbar-left navbar__items">
          <NavbarLogo />
          {items.map((item) => (
            <NavLink
              key={item.label}
              item={item}
              pathname={pathname}
              className="navbar__item navbar__link"
              activeClassName="navbar__link--active"
            />
          ))}
          <VersionDropdownDesktop />
          <div>
            <SearchBar />
          </div>
        </div>
        <div className="layout-navbar-right navbar__items navbar__items--right">
          <a
            href={GITHUB_TREE_URL}
            target="_blank"
            rel="noopener noreferrer"
            className="navbar__item navbar__link navbar-link-github navbar-item-collapse-mobile"
            aria-label="QueryFlux repository on GitHub"
          >
            <GitHubIcon size={22} />
          </a>
          <div className="qf-mobile-toggle-wrap">
            <button
              ref={toggleRef}
              onClick={toggle}
              aria-label="Toggle navigation bar"
              aria-expanded={shown}
              className="navbar__toggle clean-btn"
              type="button"
            >
              <MenuIcon />
            </button>
          </div>
        </div>
      </div>
      <div role="presentation" className="navbar-sidebar__backdrop" onClick={close} />
      {drawerRendered && (
        <div className="layout-navbar-sidebar navbar-sidebar">
          <div className="navbar-sidebar__brand">
            <NavbarLogo />
            <button
              type="button"
              aria-label="Close navigation bar"
              className="clean-btn navbar-sidebar__close"
              onClick={close}
            >
              <CloseIcon />
            </button>
          </div>
          <div
            className={clsx(
              "navbar-sidebar__items",
              showDocsMenu && "navbar-sidebar__items--show-secondary"
            )}
          >
            <div
              className="layout-navbar-sidebar-panel navbar-sidebar__item menu"
              inert={showDocsMenu}
            >
              <ul className="menu__list">
                {items.map((item) => (
                  <li key={item.label} className="menu__list-item">
                    <NavLink
                      item={item}
                      pathname={pathname}
                      className="menu__link"
                      activeClassName="menu__link--active"
                      onClick={toggle}
                    />
                  </li>
                ))}
                <VersionDropdownMobile onNavigate={toggle} />
                <li className="menu__list-item">
                  <a
                    href={GITHUB_TREE_URL}
                    target="_blank"
                    rel="noopener noreferrer"
                    className="menu__link navbar-link-github navbar-item-collapse-mobile"
                    aria-label="QueryFlux repository on GitHub"
                    onClick={toggle}
                  >
                    <GitHubIcon size={22} />
                  </a>
                </li>
              </ul>
            </div>
            <div
              className="layout-navbar-sidebar-panel navbar-sidebar__item menu"
              inert={!showDocsMenu}
            >
              <button
                type="button"
                className="clean-btn navbar-sidebar__back"
                onClick={() => setWentBack(true)}
              >
                ← Back to main menu
              </button>
              {renderMobileMenu?.(toggle)}
            </div>
          </div>
        </div>
      )}
    </nav>
  );
}
