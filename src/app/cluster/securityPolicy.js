"use client";

import { useEffect, useState } from "react";

function unexpired(value, now) {
  const expiry = typeof value === "string" && value ? Date.parse(value) : NaN;
  return Number.isFinite(now) && Number.isFinite(expiry) && expiry > now;
}

export function hasSensitiveActionAllowance(value, now = Date.now()) {
  return value?.sensitive_actions_allowed === true && unexpired(value.sensitive_actions_expires_at, now);
}

export function hasCurrentMfa(value, now = Date.now()) {
  return value?.mfa_fresh === true && unexpired(value.mfa_expires_at, now);
}

export function isPasswordMode(value) {
  return value?.security_mode === "password" && value?.mfa_required === false;
}

export function useSecurityTime() {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, []);
  return now;
}
