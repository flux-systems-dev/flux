import { cn } from "../../lib/utils";

export function FluxMark({ className }: { className?: string }) {
  return (
    <svg viewBox="0 0 24 24" className={cn("h-5 w-5 shrink-0", className)} aria-hidden="true">
      <path
        d="M12 0c8.6 0 12 3.4 12 12s-3.4 12-12 12S0 20.6 0 12 3.4 0 12 0Z"
        fill="#EDEDED"
      />
      <path
        d="M7.5 8h9M7.5 12h6M7.5 16h3"
        stroke="#0A0A0A"
        strokeWidth="2.2"
        strokeLinecap="round"
      />
    </svg>
  );
}
