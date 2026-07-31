import { StrictMode } from "react";
import { createRoot } from "react-dom/client";

import App from "./App";
import "./styles.css";
import { RouterProvider } from "./utils/router";

const root = document.getElementById("root");
if (root === null) {
  throw new Error("Oracle workbench root element is missing.");
}

createRoot(root).render(
  <StrictMode>
    <RouterProvider>
      <App />
    </RouterProvider>
  </StrictMode>,
);
