import { createFileRoute } from "@tanstack/react-router";
import { RunComparisonPage } from "../pages/experiments/RunComparisonPage";

export const Route = createFileRoute("/experiments/$experimentId/compare")({
  component: RunComparisonPage,
});
