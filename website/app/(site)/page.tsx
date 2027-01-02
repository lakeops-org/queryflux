import HomeHero from "@/components/home/HomeHero";
import EngineStrip from "@/components/home/EngineStrip";
import HomeComparison from "@/components/home/HomeComparison";
import HomeArchitecture from "@/components/home/HomeArchitecture";
import HomePillars from "@/components/home/HomePillars";
import HomeUseCases from "@/components/home/HomeUseCases";
import HomeCommunity from "@/components/home/HomeCommunity";
import HomeAgents from "@/components/home/HomeAgents";
import HomeFaq from "@/components/home/HomeFaq";
import HomeProduction from "@/components/home/HomeProduction";
import styles from "@/components/home/styles.module.css";
import { RootPageUrls } from "@/components/seo-tags";
import { pageMetadata } from "@/lib/seo";

/** 140 to 160 characters, so search results show it whole. */
const HOME_DESCRIPTION =
  "One SQL endpoint for tools and AI agents over the engines you already run. Open-source proxy with query routing, dialect translation and SQL guardrails.";

/** With " | QueryFlux" the full title stays under 60 characters. */
const HOME_PAGE_TITLE = "Open-source multi-engine SQL proxy and router";

export const metadata = pageMetadata({
  title: HOME_PAGE_TITLE,
  description: HOME_DESCRIPTION,
  pathname: "/",
  fullSocialCard: true,
});

export default function Home() {
  return (
    <div className={styles.home}>
      <RootPageUrls />
      <HomeHero />
      <main>
        <EngineStrip />
        <HomeAgents />
        <HomeComparison />
        <HomeArchitecture />
        <HomePillars />
        <HomeUseCases />
        <HomeProduction />
        <HomeFaq />
        <HomeCommunity />
      </main>
    </div>
  );
}
