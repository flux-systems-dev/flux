import React, { useEffect, useState } from "react";
import { RefreshCw } from "lucide-react";
import type { CodecConfig } from "../types/ui";
import { testCodecConnection } from "../api/codec";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "./ui/dialog";
import { Button } from "./ui/button";
import { Input } from "./ui/input";
import { Checkbox } from "./ui/checkbox";
import { Separator } from "./ui/separator";

interface SettingsModalProps {
  open: boolean;
  apiKey: string;
  codecConfig: CodecConfig;
  embeddedMode?: boolean;
  onClose: () => void;
  onSave: (nextApiKey: string, nextCodec: CodecConfig) => void;
}

export const SettingsModal: React.FC<SettingsModalProps> = ({
  open,
  apiKey,
  codecConfig,
  embeddedMode = false,
  onClose,
  onSave,
}) => {
  const [draftApiKey, setDraftApiKey] = useState(apiKey);
  const [draftCodec, setDraftCodec] = useState<CodecConfig>(codecConfig);
  const [testing, setTesting] = useState(false);
  const [testResult, setTestResult] = useState<{
    ok: boolean;
    message: string;
  } | null>(null);
  const [headerJsonError, setHeaderJsonError] = useState<string | null>(null);

  useEffect(() => {
    if (open) {
      setDraftApiKey(apiKey);
      setDraftCodec(codecConfig);
      setTestResult(null);
      setHeaderJsonError(null);
    }
  }, [open, apiKey, codecConfig]);

  const validateHeadersJson = (raw: string): boolean => {
    const trimmed = raw.trim();
    if (!trimmed) {
      setHeaderJsonError(null);
      return true;
    }
    try {
      const parsed = JSON.parse(trimmed);
      if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
        setHeaderJsonError('Headers must be a JSON object, e.g. {"X-Key-Id": "k1"}');
        return false;
      }
      setHeaderJsonError(null);
      return true;
    } catch (err) {
      setHeaderJsonError(
        err instanceof Error ? `Invalid JSON: ${err.message}` : "Invalid JSON"
      );
      return false;
    }
  };

  const handleTestCodec = async () => {
    if (!validateHeadersJson(draftCodec.customHeadersJson)) return;
    setTesting(true);
    setTestResult(null);
    try {
      const res = await testCodecConnection(draftCodec);
      setTestResult({ ok: res.ok, message: res.message });
    } finally {
      setTesting(false);
    }
  };

  const handleSave = (e: React.FormEvent) => {
    e.preventDefault();
    if (!validateHeadersJson(draftCodec.customHeadersJson)) return;
    onSave(embeddedMode ? "" : draftApiKey.trim(), {
      ...draftCodec,
      endpoint: draftCodec.endpoint.trim(),
      bearerToken: draftCodec.bearerToken.trim(),
      customHeadersJson: draftCodec.customHeadersJson.trim(),
    });
    onClose();
  };

  return (
    <Dialog open={open} onOpenChange={(next) => !next && onClose()}>
      <DialogContent data-testid="settings-modal" className="max-w-lg">
        <DialogHeader>
          <DialogTitle>
            {embeddedMode ? "PayloadCodec Settings" : "Codec & Auth Settings"}
          </DialogTitle>
          <DialogDescription>
            {embeddedMode
              ? "Local Temporal PayloadCodec Server configuration. Workspace authentication is managed automatically by your session."
              : "Bearer authentication and local Temporal PayloadCodec Server configuration."}
          </DialogDescription>
        </DialogHeader>

        <form onSubmit={handleSave} className="space-y-4">
          {!embeddedMode && (
            <>
              <div className="space-y-1.5">
                <label
                  htmlFor="settings-api-key"
                  className="block text-xs font-medium text-foreground"
                >
                  Bearer API Key
                </label>
                <Input
                  id="settings-api-key"
                  data-testid="settings-api-key-input"
                  type="password"
                  autoComplete="off"
                  value={draftApiKey}
                  onChange={(e) => setDraftApiKey(e.target.value)}
                  placeholder="flx_key_... (optional when unauthenticated)"
                  className="font-mono"
                />
              </div>

              <Separator />
            </>
          )}

          <div className="space-y-3">
            <div className="flex items-center justify-between">
              <div>
                <div className="text-xs font-medium text-foreground">
                  Local PayloadCodec Server
                </div>
                <div className="text-[11px] text-muted-foreground">
                  Browser-side <code className="font-mono">/encode</code> and{" "}
                  <code className="font-mono">/decode</code>. Keys stay on your machine.
                </div>
              </div>
              <label className="inline-flex cursor-pointer items-center gap-2 text-xs text-foreground">
                <Checkbox
                  data-testid="codec-enabled-checkbox"
                  checked={draftCodec.enabled}
                  onCheckedChange={(checked) =>
                    setDraftCodec((prev) => ({ ...prev, enabled: checked === true }))
                  }
                />
                <span>Enabled</span>
              </label>
            </div>

            <div className="grid grid-cols-1 gap-2.5 sm:grid-cols-2">
              <div className="space-y-1">
                <label className="block text-[11px] text-muted-foreground">
                  Codec Server URL
                </label>
                <Input
                  type="url"
                  data-testid="codec-endpoint-input"
                  value={draftCodec.endpoint}
                  onChange={(e) =>
                    setDraftCodec((prev) => ({ ...prev, endpoint: e.target.value }))
                  }
                  placeholder="http://127.0.0.1:8888"
                  className="font-mono"
                />
              </div>
              <div className="space-y-1">
                <label className="block text-[11px] text-muted-foreground">
                  Codec Bearer Token
                </label>
                <Input
                  type="password"
                  data-testid="codec-token-input"
                  value={draftCodec.bearerToken}
                  onChange={(e) =>
                    setDraftCodec((prev) => ({ ...prev, bearerToken: e.target.value }))
                  }
                  placeholder="Optional"
                  className="font-mono"
                />
              </div>
            </div>

            <div className="space-y-1">
              <label className="block text-[11px] text-muted-foreground">
                Custom Headers JSON
              </label>
              <Input
                type="text"
                data-testid="codec-headers-input"
                value={draftCodec.customHeadersJson}
                onChange={(e) => {
                  setDraftCodec((prev) => ({
                    ...prev,
                    customHeadersJson: e.target.value,
                  }));
                  if (headerJsonError) validateHeadersJson(e.target.value);
                }}
                placeholder='{"X-Namespace": "default"}'
                className="font-mono"
              />
              {headerJsonError && (
                <div className="font-mono text-[11px] text-[#FF6166]">
                  {headerJsonError}
                </div>
              )}
            </div>

            <label className="inline-flex cursor-pointer items-center gap-2 text-xs text-muted-foreground">
              <Checkbox
                data-testid="codec-encode-outbound-checkbox"
                checked={draftCodec.encodeOutbound}
                onCheckedChange={(checked) =>
                  setDraftCodec((prev) => ({
                    ...prev,
                    encodeOutbound: checked === true,
                  }))
                }
              />
              <span>Encrypt outbound Start, Signal, Query, and Update payloads</span>
            </label>

            <div className="flex flex-wrap items-center gap-2.5 pt-1">
              <Button
                type="button"
                variant="outline"
                size="xs"
                data-testid="test-codec-connection-btn"
                disabled={testing}
                onClick={handleTestCodec}
              >
                <RefreshCw className={`h-3 w-3 ${testing ? "animate-spin" : ""}`} />
                <span>{testing ? "Testing..." : "Test Codec Connection"}</span>
              </Button>

              {testResult && (
                <span
                  data-testid="codec-test-result"
                  className={`inline-flex items-center gap-1.5 font-mono text-[11px] ${
                    testResult.ok ? "text-[#3FB950]" : "text-[#FF6166]"
                  }`}
                >
                  <span
                    className={`h-1.5 w-1.5 rounded-full ${
                      testResult.ok ? "bg-[#17B169]" : "bg-[#E5484D]"
                    }`}
                  />
                  <span>{testResult.message}</span>
                </span>
              )}
            </div>
          </div>

          <DialogFooter>
            <Button
              type="button"
              variant="ghost"
              size="sm"
              data-testid="close-settings-btn"
              onClick={onClose}
            >
              Cancel
            </Button>
            <Button type="submit" variant="default" size="sm" data-testid="save-settings-btn">
              Save
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
};
