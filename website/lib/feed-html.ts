import { Fragment, createElement, isValidElement, type ReactNode } from "react";

type Props = Record<string, unknown>;

const CLIENT_REFERENCE = Symbol.for("react.client.reference");

const isClientComponent = (type: object) =>
  "$$typeof" in type && type.$$typeof === CLIENT_REFERENCE;

/** Feed readers show posts outside the site, so links and images need full URLs. */
function withAbsoluteUrls(props: Props, baseUrl: string): Props {
  const absolute = { ...props };
  for (const name of ["href", "src"]) {
    const value = props[name];
    if (typeof value === "string") absolute[name] = new URL(value, baseUrl).href;
  }
  return absolute;
}

/**
 * Reduces rendered Markdown to plain HTML elements. Server components are
 * called. Client components can't be: those with an href are links and become
 * <a>, the others only add buttons and are replaced by their children.
 */
async function toHtmlElements(node: ReactNode, baseUrl: string): Promise<ReactNode> {
  const resolved = await node;
  if (Array.isArray(resolved)) {
    const children = await Promise.all(resolved.map((child) => toHtmlElements(child, baseUrl)));
    return createElement(Fragment, null, ...children);
  }
  if (!isValidElement<Props>(resolved)) return resolved as ReactNode;

  const { type, props } = resolved;
  if (typeof type === "function" && !isClientComponent(type)) {
    const component = type as (props: Props) => ReactNode;
    return toHtmlElements(component(props), baseUrl);
  }

  const { children, ...attributes } = props;
  const content = await toHtmlElements(children as ReactNode, baseUrl);
  const tag = typeof type === "string" ? type : "href" in props ? "a" : undefined;
  if (!tag) return content;
  // Void elements such as <img> must not get a children argument.
  const args = content === undefined ? [] : [content];
  return createElement(tag, withAbsoluteUrls(attributes, baseUrl), ...args);
}

/** Static HTML of rendered Markdown, for feeds. */
export async function renderFeedHtml(content: ReactNode, baseUrl: string): Promise<string> {
  // Imported on demand: Next.js rejects a static import of it in server code.
  const { renderToStaticMarkup } = await import("react-dom/server");
  return renderToStaticMarkup(await toHtmlElements(content, baseUrl));
}
