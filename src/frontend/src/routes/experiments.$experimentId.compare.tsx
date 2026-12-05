import { createFileRoute } from "@tanstack/react-router";
import { RunComparisonPage } from "../features/experiments/RunComparisonPage";

export const Route = createFileRoute("/experiments/$experimentId/compare")({
  component: RunComparisonPage,
});
