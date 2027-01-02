"use client";

import clsx from "clsx";
import { useState, type MouseEvent } from "react";
import {
  containsPath,
  firstPageIn,
  type SidebarCategory,
  type SidebarItem,
  type SidebarLink,
} from "./sidebar-items";
import Link from "@/components/link";
import Collapsible from "@/components/navbar/collapsible";
import { isInternalUrl } from "@/lib/routes";
import styles from "./sidebar.module.css";

type SharedProps = {
  activePath: string;
  /** Nesting depth, starting at 1. */
  level: number;
  /** Set inside categories: 0 while the category is open, so that Tab stops at the links in Safari too. */
  tabIndex?: number;
  /** Called when a link to a docs page is followed, so the mobile drawer can close. */
  onNavigate?: () => void;
};

function LinkItem({
  item,
  activePath,
  level,
  tabIndex,
  onNavigate,
}: SharedProps & {
  item: SidebarLink;
}) {
  const isActive = item.href === activePath;
  const isInternal = isInternalUrl(item.href);
  return (
    <li
      className={clsx(
        "doc-sidebar-item-link",
        `doc-sidebar-item-link-level-${level}`,
        "menu__list-item"
      )}
    >
      <Link
        className={clsx(
          "menu__link",
          !isInternal && styles.externalLink,
          isActive && "menu__link--active"
        )}
        aria-current={isActive ? "page" : undefined}
        tabIndex={tabIndex}
        to={item.href}
        onClick={isInternal ? onNavigate : undefined}
      >
        <span className={styles.linkLabel}>{item.label}</span>
        {!isInternal && (
          <svg
            width="13.5"
            height="13.5"
            role="img"
            aria-label="(opens in new tab)"
            className={styles.externalIcon}
          >
            <use href="#icon-external-link" />
          </svg>
        )}
      </Link>
    </li>
  );
}

function CategoryItem({
  item,
  activePath,
  level,
  tabIndex,
  onNavigate,
}: SharedProps & {
  item: SidebarCategory;
}) {
  const isActive = containsPath(item, activePath);
  const isCurrentPage = item.href === activePath;
  const [collapsed, setCollapsed] = useState(isActive ? false : item.collapsed);

  // Opens when a navigation leads to a page inside it.
  const [seenPath, setSeenPath] = useState(activePath);
  if (seenPath !== activePath) {
    setSeenPath(activePath);
    if (isActive) setCollapsed(false);
  }

  const toggle = (event: MouseEvent) => {
    event.preventDefault();
    setCollapsed(!collapsed);
  };
  const label = <span className={styles.categoryLinkLabel}>{item.label}</span>;
  const linkClassName = clsx(
    styles.categoryLink,
    "menu__link menu__link--sublist",
    isActive && "menu__link--active"
  );

  return (
    <li
      className={clsx(
        "doc-sidebar-item-category",
        `doc-sidebar-item-category-level-${level}`,
        "menu__list-item",
        collapsed && "menu__list-item--collapsed"
      )}
    >
      <div
        className={clsx(
          "menu__list-item-collapsible",
          isCurrentPage && "menu__list-item-collapsible--active"
        )}
      >
        {item.href ? (
          <>
            <Link
              className={linkClassName}
              aria-current={isCurrentPage ? "page" : undefined}
              tabIndex={tabIndex}
              to={item.href}
              onClick={(event) => {
                onNavigate?.();
                // On its own page the link opens and closes the category.
                if (isCurrentPage) toggle(event);
                else setCollapsed(false);
              }}
            >
              {label}
            </Link>
            <button
              aria-label={`${collapsed ? "Expand" : "Collapse"} sidebar category '${item.label}'`}
              aria-expanded={!collapsed}
              type="button"
              className="clean-btn menu__caret"
              onClick={toggle}
            />
          </>
        ) : (
          // A button that, before JavaScript loads, still leads to the category's first page.
          <a
            className={clsx(linkClassName, "menu__link--sublist-caret")}
            role="button"
            aria-expanded={!collapsed}
            tabIndex={tabIndex}
            href={firstPageIn(item) ?? "#"}
            onClick={toggle}
          >
            {label}
          </a>
        )}
      </div>
      <Collapsible lazy as="ul" className="menu__list" collapsed={collapsed}>
        <Items
          items={item.items}
          activePath={activePath}
          level={level + 1}
          tabIndex={collapsed ? -1 : 0}
          onNavigate={onNavigate}
        />
      </Collapsible>
    </li>
  );
}

function Items({ items, ...shared }: SharedProps & { items: SidebarItem[] }) {
  return items.map((item) =>
    item.type === "category" ? (
      <CategoryItem key={item.label} item={item} {...shared} />
    ) : (
      <LinkItem key={item.href} item={item} {...shared} />
    )
  );
}

/** The docs menu, shown in the left column on desktop and in the navbar drawer on mobile. */
export default function Sidebar({
  items,
  activePath,
  onNavigate,
}: {
  items: SidebarItem[];
  activePath: string;
  onNavigate?: () => void;
}) {
  return (
    <ul className="doc-sidebar-menu menu__list">
      <Items items={items} activePath={activePath} level={1} onNavigate={onNavigate} />
    </ul>
  );
}
