"use client";

import { Children, isValidElement } from "react";
import * as Select from "@radix-ui/react-select";

const EMPTY = "__forest_empty_select_value__";

export default function ClusterSelect({ children, value, defaultValue, onChange, className = "", name, required, disabled, ...props }) {
  const options = Children.toArray(children).filter(child => isValidElement(child) && child.type === "option");
  const selected = value ?? defaultValue ?? String(options.find(option => !option.props.disabled)?.props.value ?? options[0]?.props.children ?? "");
  const radixValue = String(selected) || EMPTY;
  const items = options.map(option => {
    const raw = String(option.props.value ?? option.props.children);
    return { value: raw || EMPTY, label: option.props.children, disabled: option.props.disabled, key: option.key || raw };
  });
  return <Select.Root name={name} required={required} disabled={disabled} value={value === undefined ? undefined : radixValue} defaultValue={value === undefined ? radixValue : undefined} onValueChange={next => onChange?.({ target: { value: next === EMPTY ? "" : next } })}>
    <Select.Trigger {...props} className={`cluster-select-trigger ${className}`} aria-label={props["aria-label"]}>
      <Select.Value placeholder="Choose an option" />
      <Select.Icon className="cluster-select-chevron" aria-hidden="true">⌄</Select.Icon>
    </Select.Trigger>
    <Select.Portal>
      <Select.Content className="cluster-select-content" position="popper" sideOffset={5} collisionPadding={8}>
        <Select.Viewport className="cluster-select-viewport">
          {items.map(item => <Select.Item key={item.key} value={item.value} disabled={item.disabled} className="cluster-select-item">
            <Select.ItemText>{item.label}</Select.ItemText>
            <Select.ItemIndicator className="cluster-select-check" aria-hidden="true">✓</Select.ItemIndicator>
          </Select.Item>)}
        </Select.Viewport>
      </Select.Content>
    </Select.Portal>
  </Select.Root>;
}
