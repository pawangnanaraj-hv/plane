/**
 * Copyright (c) 2023-present Plane Software, Inc. and contributors
 * SPDX-License-Identifier: AGPL-3.0-only
 * See the LICENSE file for details.
 */

import { useState } from "react";
import { observer } from "mobx-react";
import { useParams } from "next/navigation";
import useSWR, { mutate } from "swr";
import { Check, Pencil, Plus, X } from "lucide-react";
// plane imports
import { EUserPermissions, EUserPermissionsLevel } from "@plane/constants";
import { useTranslation } from "@plane/i18n";
import { TOAST_TYPE, setToast } from "@plane/propel/toast";
import { EIssuePropertyType, type TIssueProperty } from "@plane/types";
import { Input, Loader } from "@plane/ui";
// hooks
import { useUserPermissions } from "@/hooks/store/user";
// services
import { IssueTypeService } from "@/services/issue-type.service";

const issueTypeService = new IssueTypeService();

const PROPERTY_TYPE_LABEL: Record<string, string> = {
  [EIssuePropertyType.OPTION]: "Select",
  [EIssuePropertyType.TEXT]: "Text",
  [EIssuePropertyType.DECIMAL]: "Number",
  [EIssuePropertyType.BOOLEAN]: "Boolean",
  [EIssuePropertyType.DATETIME]: "Date",
  [EIssuePropertyType.URL]: "URL",
  [EIssuePropertyType.RELATION]: "Relation",
};

// A field is stored as one IssueProperty per work-item type, so "which types
// support this field" == which types have a row, and value edits / type toggles
// must be applied across all of them.
type TFieldInstance = { propertyId: string; typeId: string; typeName: string; options: { id: string; name: string }[] };
type TAggregatedField = {
  display_name: string;
  property_type: EIssuePropertyType;
  is_multi: boolean;
  description: string;
  relation_type: TIssueProperty["relation_type"];
  instances: TFieldInstance[];
  valueNames: string[];
};

export const WorkItemFieldsList = observer(function WorkItemFieldsList() {
  const { workspaceSlug, projectId } = useParams();
  const { t } = useTranslation();
  const { allowPermissions } = useUserPermissions();
  const slug = workspaceSlug?.toString();
  const pid = projectId?.toString();

  const canEdit = allowPermissions([EUserPermissions.ADMIN], EUserPermissionsLevel.PROJECT);

  const swrKey = slug && pid ? `WORK_ITEM_FIELDS_${slug}_${pid}` : null;
  const { data, isLoading } = useSWR(swrKey, async () => {
    const types = await issueTypeService.list(slug as string, pid as string);
    const rows = (
      await Promise.all(
        types.map((type) =>
          issueTypeService
            .listProperties(slug as string, pid as string, type.id)
            .then((properties) => properties.map((property) => ({ property, typeId: type.id, typeName: type.name })))
        )
      )
    ).flat();
    return { types, rows };
  });
  const refresh = () => mutate(swrKey);

  const [busy, setBusy] = useState(false);
  const [addingFor, setAddingFor] = useState<string | null>(null);
  const [addValue, setAddValue] = useState("");
  const [editing, setEditing] = useState<{ field: string; value: string } | null>(null);
  const [editValue, setEditValue] = useState("");

  if (isLoading) {
    return (
      <Loader className="space-y-3">
        <Loader.Item height="80px" />
        <Loader.Item height="80px" />
        <Loader.Item height="80px" />
      </Loader>
    );
  }

  const allTypes = (data?.types ?? []).filter((tp) => tp.is_active !== false);

  const byName = new Map<string, TAggregatedField>();
  for (const { property, typeId, typeName } of data?.rows ?? []) {
    if (!property.is_active) continue;
    const aggregated = byName.get(property.display_name) ?? {
      display_name: property.display_name,
      property_type: property.property_type,
      is_multi: property.is_multi,
      description: property.description ?? "",
      relation_type: property.relation_type,
      instances: [],
      valueNames: [],
    };
    aggregated.instances.push({
      propertyId: property.id,
      typeId,
      typeName,
      options: (property.options ?? []).filter((o) => o.is_active !== false).map((o) => ({ id: o.id, name: o.name })),
    });
    for (const option of property.options ?? []) {
      if (option.name && !aggregated.valueNames.includes(option.name)) aggregated.valueNames.push(option.name);
    }
    byName.set(property.display_name, aggregated);
  }
  const fields = Array.from(byName.values()).toSorted((a, b) => a.display_name.localeCompare(b.display_name));

  const runMutation = async (work: () => Promise<void>, errorTitle: string) => {
    setBusy(true);
    try {
      await work();
      await refresh();
    } catch {
      setToast({ type: TOAST_TYPE.ERROR, title: errorTitle, message: "" });
    } finally {
      setBusy(false);
    }
  };

  // -- type membership ---------------------------------------------------
  const addToType = (field: TAggregatedField, typeId: string) =>
    runMutation(
      () =>
        issueTypeService
          .createProperty(slug as string, pid as string, typeId, {
            name: field.display_name,
            display_name: field.display_name,
            description: field.description,
            property_type: field.property_type,
            relation_type: field.relation_type ?? null,
            is_required: false,
            is_active: true,
            is_multi: field.is_multi,
            options:
              field.property_type === EIssuePropertyType.OPTION
                ? field.valueNames.map((name) => ({ name }))
                : undefined,
          })
          .then(() => undefined),
      t("project_settings.fields.toasts.add_type_error")
    );

  const removeFromType = (field: TAggregatedField, instance: TFieldInstance) => {
    if (
      field.instances.length === 1 &&
      !window.confirm(t("project_settings.fields.remove_last_type_confirm", { field: field.display_name }))
    )
      return;
    void runMutation(
      () => issueTypeService.destroyProperty(slug as string, pid as string, instance.typeId, instance.propertyId),
      t("project_settings.fields.toasts.remove_type_error")
    );
  };

  // -- option values -----------------------------------------------------
  const handleAdd = (field: TAggregatedField) => {
    const name = addValue.trim();
    if (!name) return;
    void runMutation(async () => {
      await Promise.all(
        field.instances.map((instance) =>
          instance.options.some((o) => o.name.toLowerCase() === name.toLowerCase())
            ? Promise.resolve()
            : issueTypeService.createOption(slug as string, pid as string, instance.propertyId, {
                name,
                is_active: true,
              })
        )
      );
      setAddingFor(null);
      setAddValue("");
    }, t("project_settings.fields.toasts.add_error"));
  };

  const handleRename = (field: TAggregatedField, oldName: string) => {
    const name = editValue.trim();
    if (!name || name === oldName) {
      setEditing(null);
      return;
    }
    void runMutation(async () => {
      await Promise.all(
        field.instances.map((instance) => {
          const option = instance.options.find((o) => o.name === oldName);
          return option
            ? issueTypeService.updateOption(slug as string, pid as string, instance.propertyId, option.id, { name })
            : Promise.resolve();
        })
      );
      setEditing(null);
      setEditValue("");
    }, t("project_settings.fields.toasts.rename_error"));
  };

  const handleDelete = (field: TAggregatedField, name: string) => {
    if (!window.confirm(t("project_settings.fields.delete_confirm", { value: name }))) return;
    void runMutation(async () => {
      await Promise.all(
        field.instances.map((instance) => {
          const option = instance.options.find((o) => o.name === name);
          return option
            ? issueTypeService.destroyOption(slug as string, pid as string, instance.propertyId, option.id)
            : Promise.resolve();
        })
      );
    }, t("project_settings.fields.toasts.delete_error"));
  };

  if (fields.length === 0) {
    return <p className="py-6 text-13 text-tertiary">{t("project_settings.fields.empty")}</p>;
  }

  return (
    <div className="divide-y divide-subtle rounded-md border border-subtle">
      {fields.map((field) => {
        const isOption = field.property_type === EIssuePropertyType.OPTION;
        const supportedTypeIds = new Set(field.instances.map((i) => i.typeId));
        const unsupportedTypes = allTypes.filter((tp) => !supportedTypeIds.has(tp.id));
        return (
          <div key={field.display_name} className="flex flex-col gap-2.5 px-4 py-3">
            <div className="flex flex-wrap items-center gap-2">
              <span className="text-13 font-medium text-secondary">{field.display_name}</span>
              <span className="rounded bg-layer-1 px-1.5 py-0.5 text-10 text-tertiary">
                {PROPERTY_TYPE_LABEL[field.property_type] ?? field.property_type}
                {field.is_multi ? " · multi" : ""}
              </span>
            </div>

            {/* which work-item types support this field */}
            <div className="flex flex-wrap items-center gap-1.5">
              <span className="w-12 text-10 tracking-wide text-tertiary uppercase">
                {t("project_settings.fields.types_label")}
              </span>
              {field.instances.map((instance) => (
                <span
                  key={instance.typeId}
                  className="group flex items-center gap-1 rounded-md border border-subtle bg-layer-1 px-2 py-0.5 text-11 text-secondary"
                >
                  {instance.typeName}
                  {canEdit && (
                    <button
                      disabled={busy}
                      className="hover:text-danger text-tertiary opacity-0 group-hover:opacity-100"
                      title={t("project_settings.fields.remove_type")}
                      onClick={() => removeFromType(field, instance)}
                    >
                      <X className="size-3" />
                    </button>
                  )}
                </span>
              ))}
              {canEdit &&
                unsupportedTypes.map((tp) => (
                  <button
                    key={tp.id}
                    disabled={busy}
                    className="flex items-center gap-0.5 rounded-md border border-dashed border-subtle px-2 py-0.5 text-11 text-tertiary hover:text-secondary"
                    title={t("project_settings.fields.add_type")}
                    onClick={() => addToType(field, tp.id)}
                  >
                    <Plus className="size-3" /> {tp.name}
                  </button>
                ))}
            </div>

            {/* option values (only for select fields) */}
            {isOption && (
              <div className="flex flex-wrap items-center gap-1.5">
                <span className="w-12 text-10 tracking-wide text-tertiary uppercase">
                  {t("project_settings.fields.values_label")}
                </span>
                {field.valueNames.map((value) =>
                  editing && editing.field === field.display_name && editing.value === value ? (
                    <span key={value} className="flex items-center gap-1">
                      <Input
                        className="h-7 w-40 text-12"
                        value={editValue}
                        onChange={(e) => setEditValue(e.target.value)}
                        onKeyDown={(e) => e.key === "Enter" && handleRename(field, value)}
                      />
                      <button
                        disabled={busy}
                        onClick={() => handleRename(field, value)}
                        className="text-tertiary hover:text-secondary"
                      >
                        <Check className="size-3.5" />
                      </button>
                      <button onClick={() => setEditing(null)} className="text-tertiary hover:text-secondary">
                        <X className="size-3.5" />
                      </button>
                    </span>
                  ) : (
                    <span
                      key={value}
                      className="group flex items-center gap-1 rounded-md bg-layer-1 px-2 py-0.5 text-11 text-secondary"
                    >
                      {value}
                      {canEdit && (
                        <>
                          <button
                            className="text-tertiary opacity-0 group-hover:opacity-100 hover:text-secondary"
                            onClick={() => {
                              setEditing({ field: field.display_name, value });
                              setEditValue(value);
                            }}
                          >
                            <Pencil className="size-3" />
                          </button>
                          <button
                            disabled={busy}
                            className="hover:text-danger text-tertiary opacity-0 group-hover:opacity-100"
                            onClick={() => handleDelete(field, value)}
                          >
                            <X className="size-3" />
                          </button>
                        </>
                      )}
                    </span>
                  )
                )}
                {field.valueNames.length === 0 && addingFor !== field.display_name && (
                  <span className="text-11 text-tertiary">{t("project_settings.fields.no_options")}</span>
                )}
                {canEdit &&
                  (addingFor === field.display_name ? (
                    <span className="flex items-center gap-1">
                      <Input
                        className="h-7 w-40 text-12"
                        value={addValue}
                        placeholder={t("project_settings.fields.value_placeholder")}
                        onChange={(e) => setAddValue(e.target.value)}
                        onKeyDown={(e) => e.key === "Enter" && handleAdd(field)}
                      />
                      <button
                        disabled={busy}
                        onClick={() => handleAdd(field)}
                        className="text-tertiary hover:text-secondary"
                      >
                        <Check className="size-3.5" />
                      </button>
                      <button
                        onClick={() => {
                          setAddingFor(null);
                          setAddValue("");
                        }}
                        className="text-tertiary hover:text-secondary"
                      >
                        <X className="size-3.5" />
                      </button>
                    </span>
                  ) : (
                    <button
                      className="flex items-center gap-0.5 rounded-md border border-dashed border-subtle px-2 py-0.5 text-11 text-tertiary hover:text-secondary"
                      onClick={() => {
                        setAddingFor(field.display_name);
                        setAddValue("");
                      }}
                    >
                      <Plus className="size-3" /> {t("project_settings.fields.add_value")}
                    </button>
                  ))}
              </div>
            )}
          </div>
        );
      })}
    </div>
  );
});
