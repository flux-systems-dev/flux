import React from "react";
import { X } from "lucide-react";
import type { ToastMessage } from "../types/ui";

export const ToastStack: React.FC<{
  toasts: ToastMessage[];
  onDismiss: (id: string) => void;
}> = ({ toasts, onDismiss }) => {
  if (toasts.length === 0) return null;

  return (
    <div
      data-testid="toast-stack"
      className="pointer-events-none fixed bottom-4 right-4 z-50 flex max-w-sm flex-col gap-2"
    >
      {toasts.map((t) => {
        let dotCls = "bg-[#3291FF]";
        if (t.kind === "success") dotCls = "bg-[#17B169]";
        else if (t.kind === "error") dotCls = "bg-[#E5484D]";
        else if (t.kind === "warn") dotCls = "bg-[#F5A623]";

        return (
          <div
            key={t.id}
            data-testid={`toast-${t.kind}`}
            className="pointer-events-auto flex items-start gap-2.5 rounded-lg border border-border bg-card px-3.5 py-2.5 shadow-2xl"
          >
            <span className={`mt-1.5 h-1.5 w-1.5 shrink-0 rounded-full ${dotCls}`} />
            <div className="min-w-0 flex-1">
              <div className="text-xs font-medium text-foreground">{t.title}</div>
              {t.detail && (
                <div className="mt-0.5 break-words font-mono text-[11px] text-muted-foreground">
                  {t.detail}
                </div>
              )}
            </div>
            <button
              type="button"
              onClick={() => onDismiss(t.id)}
              className="rounded p-0.5 text-faint transition-colors hover:text-foreground"
              aria-label="Dismiss notification"
            >
              <X className="h-3.5 w-3.5" />
            </button>
          </div>
        );
      })}
    </div>
  );
};
