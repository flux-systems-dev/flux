import * as React from "react";
import { Slot } from "@radix-ui/react-slot";
import { cva, type VariantProps } from "class-variance-authority";
import { cn } from "../../lib/utils";

const buttonVariants = cva(
  "inline-flex shrink-0 items-center justify-center gap-1.5 whitespace-nowrap rounded-md font-medium tracking-[-0.01em] transition-colors focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring disabled:pointer-events-none disabled:opacity-45",
  {
    variants: {
      variant: {
        default: "bg-[#EDEDED] text-[#0A0A0A] hover:bg-white",
        blue: "border border-[#0070F3]/40 bg-[#0070F3]/15 text-[#52A8FF] hover:bg-[#0070F3]/25",
        secondary: "bg-secondary text-secondary-foreground hover:bg-[#2A2A2A]",
        outline:
          "border border-border bg-[#111111] text-foreground hover:bg-muted hover:border-zinc-700",
        ghost: "text-muted-foreground hover:bg-muted hover:text-foreground",
        destructive:
          "border border-[#E5484D]/35 bg-[#E5484D]/15 text-[#FF6166] hover:bg-[#E5484D]/25",
      },
      size: {
        default: "h-9 px-3.5 text-[13px]",
        sm: "h-8 px-3 text-xs",
        xs: "h-7 px-2.5 text-xs",
        icon: "h-8 w-8",
      },
    },
    defaultVariants: {
      variant: "default",
      size: "default",
    },
  }
);

export interface ButtonProps
  extends React.ButtonHTMLAttributes<HTMLButtonElement>,
    VariantProps<typeof buttonVariants> {
  asChild?: boolean;
}

const Button = React.forwardRef<HTMLButtonElement, ButtonProps>(
  ({ className, variant, size, asChild = false, ...props }, ref) => {
    const Comp = asChild ? Slot : "button";
    return (
      <Comp
        className={cn(buttonVariants({ variant, size, className }))}
        ref={ref}
        {...props}
      />
    );
  }
);
Button.displayName = "Button";

export { Button, buttonVariants };
