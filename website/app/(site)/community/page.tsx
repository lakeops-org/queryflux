import Community, {
  COMMUNITY_DESCRIPTION,
  COMMUNITY_PAGE_TITLE,
} from "@/components/community/community-page";
import { pageMetadata } from "@/lib/seo";

export const metadata = pageMetadata({
  title: COMMUNITY_PAGE_TITLE,
  description: COMMUNITY_DESCRIPTION,
  pathname: "/community",
  fullSocialCard: true,
});

export default Community;
