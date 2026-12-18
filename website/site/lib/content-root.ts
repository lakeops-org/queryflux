import path from "node:path";

/**
 * The folder holding the site content (docs, versioned docs, blog, static).
 * While the Docusaurus site is still in place, that is the parent `website/`.
 */
export const WEBSITE_DIR = path.resolve(process.cwd(), "..");
