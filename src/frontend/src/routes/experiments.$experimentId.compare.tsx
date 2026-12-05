import { createFileRoute } from "@tanstack/react-router";
import { RunComparsionPage } from "../features/experiments/RunComparsionPage";

export const Route = createFileRoute("/experiments/$experimentId/compare")({
  component: RunComparsionPage,
});
