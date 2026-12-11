import * as React from "react";
import { cva, type VariantProps } from "class-variance-authority";
import { cn } from "../../lib/utils";

const badgeVariants = cva(
  "inline-flex items-center gap-1.5 rounded-md border px-2 py-0.5 font-mono text-[11px] font-medium transition-colors",
  {
    variants: {
      variant: {
        outline: "border-border bg-muted/50 text-muted-foreground",
        secondary: "border-transparent bg-secondary text-foreground",
        blue: "border-[#0070F3]/30 bg-[#0070F3]/15 text-[#52A8FF]",
        green: "border-[#17B169]/30 bg-[#17B169]/15 text-[#3FB950]",
        amber: "border-[#F5A623]/30 bg-[#F5A623]/15 text-[#FFB224]",
        red: "border-[#E5484D]/30 bg-[#E5484D]/15 text-[#FF6166]",
        purple: "border-[#8E4EC6]/30 bg-[#8E4EC6]/15 text-[#C084FC]",
        neutral: "border-zinc-700/60 bg-zinc-800/80 text-zinc-400",
      },
    },
    defaultVariants: {
      variant: "outline",
    },
  }
);

export interface BadgeProps
  extends React.HTMLAttributes<HTMLDivElement>,
    VariantProps<typeof badgeVariants> {}

function Badge({ className, variant, ...props }: BadgeProps) {
  return <div className={cn(badgeVariants({ variant }), className)} {...props} />;
}

export { Badge, badgeVariants };
