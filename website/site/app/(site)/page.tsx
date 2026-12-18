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

/** Kept short for search snippets (about 155 characters). */
const HOME_DESCRIPTION =
  "Open-source SQL control plane for tools and AI agents: one endpoint over the engines you run, with routing, dialect translation, guardrails and query history.";

/** With " | QueryFlux" the full title stays under 60 characters. */
const HOME_PAGE_TITLE = "One SQL endpoint for every engine and agent";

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
