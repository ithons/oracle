import { render, screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { BeliefTrace } from "./BeliefTrace";

describe("BeliefTrace", () => {
  it("provides the same forecast values as an accessible table", () => {
    render(<BeliefTrace blind={0.42} market={0.47} final={0.45} outcome={false} />);

    const graphic = screen.getByRole("img", { name: "Belief trace across the price seal" });
    expect(graphic).toHaveAccessibleDescription(
      "Blind forecast 42%. Market price 47%. Final forecast 45%. Outcome no.",
    );

    const table = screen.getByRole("table", { name: "Belief trace values" });
    const cells = within(table).getAllByRole("cell");
    expect(cells.map((cell) => cell.textContent)).toEqual(["42%", "47%", "45%", "No"]);
  });

  it("labels unavailable stages truthfully", () => {
    render(<BeliefTrace blind={null} market={null} final={null} />);

    const table = screen.getByRole("table", { name: "Belief trace values" });
    expect(within(table).getAllByText("Not reached")).toHaveLength(3);
    expect(within(table).getByText("Pending")).toBeInTheDocument();
  });
});
