# Copyright (c) 2023-present Plane Software, Inc. and contributors
# SPDX-License-Identifier: AGPL-3.0-only
# See the LICENSE file for details.

"""Jira -> Plane import engine.

Run as a Celery task. The orchestration lives in ``JiraImporter`` (importable
for tests); the ``@shared_task`` wrapper manages the job status lifecycle and
scrubs credentials when the job finishes.
"""

# Python imports
import io
from uuid import uuid4

# Django imports
from django.utils.dateparse import parse_date, parse_datetime

# Third party imports
from celery import shared_task

# Module imports
from plane.db.models import (
    Project,
    ProjectIdentifier,
    ProjectMember,
    State,
    Label,
    Module,
    ModuleIssue,
    Cycle,
    CycleIssue,
    Issue,
    IssueAssignee,
    IssueLabel,
    IssueComment,
    IssueRelation,
    IssueType,
    ProjectIssueType,
    IssueProperty,
    IssuePropertyOption,
    IssuePropertyValue,
    Estimate,
    EstimatePoint,
    FileAsset,
    User,
    Workspace,
    WorkspaceMember,
    WorkspaceMemberInvite,
    ImportJob,
)
from plane.db.models.state import DEFAULT_STATES
from plane.settings.storage import S3Storage
from plane.utils.exception_logger import log_exception
from plane.utils.jira import (
    JiraClient,
    DEFAULT_ISSUE_FIELDS,
    map_priority,
    map_status_group,
    map_relation_type,
)

ADMIN_ROLE = 20
MEMBER_ROLE = 15
EXTERNAL_SOURCE = "JIRA"

# Jira custom fields worth recreating as Plane work-item properties. Matched by
# Jira field *name* (case-insensitive) and resolved to ids at runtime, so the
# same config works across sites. Overridable via job config "custom_fields".
DEFAULT_CUSTOM_FIELD_SPECS = [
    {"name": "Story Points", "type": "DECIMAL", "multi": False},
    {"name": "Change Impact", "type": "OPTION", "multi": True},
    {"name": "Region", "type": "OPTION", "multi": False},
    {"name": "Ticket Source", "type": "OPTION", "multi": False},
    {"name": "SLA Breached", "type": "OPTION", "multi": False},
    # Client/Product are Jira "labels"-type fields, imported as their own
    # multi-select fields (not dumped into the shared label pool).
    {"name": "Product", "type": "OPTION", "multi": True},
    {"name": "Client", "type": "OPTION", "multi": True},
]

# Jira "labels"-type custom fields imported into Plane's native (shared) label
# system rather than as their own work-item property. Empty by default - add a
# field name here only if you want its values mixed into project labels.
DEFAULT_LABEL_FIELD_NAMES = []


def _empty_report():
    return {
        "projects": 0,
        "members": 0,
        "invited": 0,
        "states": 0,
        "labels": 0,
        "modules": 0,
        "cycles": 0,
        "work_items": 0,
        "comments": 0,
        "attachments": 0,
        "links": 0,
        "properties": 0,
        "property_values": 0,
        "estimates": 0,
        "estimated_items": 0,
        "errors": [],
        "phase": "queued",
    }


class JiraImporter:
    def __init__(self, job: ImportJob, client=None):
        self.job = job
        self.workspace: Workspace = job.workspace
        self.config = job.config or {}
        self.client = client or JiraClient(
            self.config.get("domain"),
            self.config.get("email"),
            self.config.get("token"),
        )
        self.initiator_id = job.initiated_by_id
        self.board_id = self.config.get("board_id")
        self.flags = self.config.get("flags", {})
        self.user_import = self.config.get("user_import", "invite")  # invite | skip
        self.state_map = self.config.get("state_map", {})
        self.priority_map = self.config.get("priority_map", {})
        self.auto_create_states = self.config.get("auto_create_states", True)
        # Optional safety caps for a first/trial run (e.g. {"max_issues": 50}).
        self.limits = self.config.get("limits", {}) or {}
        # Custom-field config (falls back to the curated defaults).
        self.custom_field_specs = self.config.get("custom_fields", DEFAULT_CUSTOM_FIELD_SPECS)
        self.label_field_names = self.config.get("label_fields", DEFAULT_LABEL_FIELD_NAMES)

        self.report = _empty_report()
        self.project = None
        self.project_key = None
        self.jira_project = {}
        self.board_name = None
        # Classic Jira projects link stories to epics via a custom "Epic Link" field.
        self.epic_link_field = None

        # lookup maps
        self.jira_user_to_plane = {}
        self.plane_states = {}
        self.plane_labels = {}
        self.plane_modules = {}
        self.plane_issue_types = {}
        self.issue_by_key = {}
        self._fields_by_key = {}
        self._parent_keys = {}
        # custom-field lookups
        self.resolved_custom_fields = []   # specs with a concrete Jira field id
        self.label_field_ids = []          # Jira field ids -> Plane labels
        self.plane_properties = {}         # (issue_type_id, field_id) -> IssueProperty
        self.property_options = {}         # (property_id, value_lower) -> IssuePropertyOption
        # estimation: Jira story points -> Plane native estimate (when the project
        # estimates in points rather than time). Decided by _detect_estimation().
        self.story_points_field_id = None
        self.use_story_points_estimate = False
        self._story_points_by_issue = {}   # plane issue id -> float story points

    # -- lifecycle ---------------------------------------------------------
    def run(self):
        self._resolve_board()
        self._ensure_project()
        if self.user_import != "skip":
            self._set_phase("members")
            self._import_members()
        self._set_phase("states")
        self._import_states()
        if self.flags.get("components", True):
            self._set_phase("modules")
            self._import_components()
        sprint_map = {}
        if self.flags.get("cycles", True):
            self._set_phase("cycles")
            sprint_map = self._import_cycles()
        self._detect_estimation()
        self._set_phase("work_items")
        self._import_issues()
        self._link_parents()
        if self.use_story_points_estimate:
            self._set_phase("estimates")
            self._import_estimates()
        if self.flags.get("comments", True):
            self._set_phase("comments")
            self._import_comments()
        if self.flags.get("attachments", True):
            self._set_phase("attachments")
            self._import_attachments()
        if self.flags.get("links", True):
            self._set_phase("links")
            self._import_links()
        if sprint_map:
            self._set_phase("cycles_assign")
            self._assign_sprints(sprint_map)
        self._set_phase("done")
        return self.report

    def _set_phase(self, phase):
        self.report["phase"] = phase
        # Persist progress so the UI poll reflects live counts.
        self.job.report = self.report
        self.job.save(update_fields=["report", "updated_at"])

    def _record_error(self, message):
        self.report["errors"].append(message[:500])

    # -- board / project ---------------------------------------------------
    def _resolve_board(self):
        board = self.client.board(self.board_id)
        self.board_name = board.get("name")
        location = board.get("location") or {}
        self.project_key = location.get("projectKey")
        if not self.project_key:
            projects = self.client.board_projects(self.board_id)
            if projects:
                self.project_key = projects[0].get("key")
        if not self.project_key:
            raise ValueError("Could not resolve a Jira project for the selected board")
        self.jira_project = self.client.project(self.project_key)
        # Best-effort discovery of the classic "Epic Link" custom field id and
        # the configured custom fields (resolved by name -> id).
        try:
            self.epic_link_field = self.client.epic_link_field_id()
        except Exception as exc:
            self._record_error(f"epic-link field: {exc}")
        try:
            self._resolve_custom_fields()
        except Exception as exc:
            self._record_error(f"custom fields: {exc}")

    def _resolve_custom_fields(self):
        """Resolve configured custom-field names to concrete Jira field ids."""
        by_name = {}
        for field in self.client.fields():
            name = (field.get("name") or "").strip().lower()
            if name and name not in by_name:
                by_name[name] = field.get("id")
        for spec in self.custom_field_specs:
            field_id = spec.get("field_id") or by_name.get(str(spec.get("name", "")).strip().lower())
            if field_id:
                self.resolved_custom_fields.append({**spec, "field_id": field_id})
        for name in self.label_field_names:
            field_id = by_name.get(str(name).strip().lower())
            if field_id:
                self.label_field_ids.append(field_id)
        # Story Points is needed for native-estimate detection regardless of how
        # it is otherwise mapped.
        self.story_points_field_id = by_name.get("story points")

    def _detect_estimation(self):
        """Decide whether this project estimates in story points (-> Plane native
        estimate) or in time. Rule: if issues set story points but original
        estimate is effectively zero, the project uses story points.
        """
        if not self.story_points_field_id:
            return
        sp_seen = False
        time_seen = False
        sampled = 0
        try:
            for jira_issue in self.client.board_issues(
                self.board_id,
                fields=[self.story_points_field_id, "timeoriginalestimate"],
                expand="",
            ):
                fields = jira_issue.get("fields", {}) or {}
                sp = fields.get(self.story_points_field_id)
                time_estimate = fields.get("timeoriginalestimate")
                if sp is not None and float(sp) > 0:
                    sp_seen = True
                if time_estimate is not None and float(time_estimate) > 0:
                    time_seen = True
                sampled += 1
                if sampled >= 300:
                    break
        except Exception as exc:
            self._record_error(f"estimation detection: {exc}")
            return
        self.use_story_points_estimate = sp_seen and not time_seen
        if self.use_story_points_estimate:
            # Story points become the native estimate, not a duplicate number field.
            self.resolved_custom_fields = [
                spec for spec in self.resolved_custom_fields if spec.get("field_id") != self.story_points_field_id
            ]

    def _unique_identifier(self, base):
        base = "".join(ch for ch in base.upper() if ch.isalnum())[:10] or "PROJ"
        identifier = base
        suffix = 1
        while ProjectIdentifier.objects.filter(name=identifier, workspace=self.workspace).exists():
            suffix += 1
            identifier = f"{base[:8]}{suffix}"
        return identifier

    def _enable_imported_features(self):
        """Turn on the project tabs for the data we're about to import, so an
        existing project doesn't hide imported cycles/modules behind off-by-
        default feature toggles."""
        updates = []
        if self.flags.get("cycles", True) and not self.project.cycle_view:
            self.project.cycle_view = True
            updates.append("cycle_view")
        if self.flags.get("components", True) and not self.project.module_view:
            self.project.module_view = True
            updates.append("module_view")
        if updates:
            self.project.save(update_fields=updates)

    def _ensure_project(self):
        target = self.config.get("target", {})
        if target.get("type") == "existing" and target.get("project_id"):
            self.project = Project.objects.get(pk=target["project_id"], workspace=self.workspace)
            self._enable_imported_features()
            return

        # Option A: one Plane project per *board*, so the external key is the
        # board id (not the Jira project key, which is shared across boards).
        board_external_id = str(self.board_id)
        existing = Project.objects.filter(
            workspace=self.workspace,
            external_source=EXTERNAL_SOURCE,
            external_id=board_external_id,
        ).first()
        if existing:
            self.project = existing
            self._enable_imported_features()
            return

        # Name the project after the board (the unit users recognise as a team).
        name = (target.get("name") or self.board_name or self.jira_project.get("name") or self.project_key)[:255]
        identifier = self._unique_identifier(target.get("identifier") or self.project_key or name)

        project = Project(
            name=name,
            identifier=identifier,
            workspace=self.workspace,
            external_source=EXTERNAL_SOURCE,
            external_id=board_external_id,
            # Enable work item types so epics + Jira custom fields can import.
            is_issue_type_enabled=True,
            # Surface the features we populate (default off would hide the tabs):
            # sprints -> Cycles, components -> Modules.
            cycle_view=self.flags.get("cycles", True),
            module_view=self.flags.get("components", True),
        )
        project.save(created_by_id=self.initiator_id)
        ProjectIdentifier.objects.create(name=project.identifier, project=project, workspace=self.workspace)
        ProjectMember.objects.get_or_create(
            project=project, member_id=self.initiator_id, defaults={"role": ADMIN_ROLE}
        )
        State.objects.bulk_create(
            [
                State(
                    name=state["name"],
                    color=state["color"],
                    project=project,
                    sequence=state["sequence"],
                    workspace=self.workspace,
                    group=state["group"],
                    default=state.get("default", False),
                    created_by_id=self.initiator_id,
                )
                for state in DEFAULT_STATES
            ]
        )
        self.project = project
        self.report["projects"] += 1

    # -- members -----------------------------------------------------------
    def _import_members(self):
        try:
            jira_users = self.client.assignable_users(self.project_key)
        except Exception as exc:
            self._record_error(f"users: {exc}")
            return
        for jira_user in jira_users:
            account_id = jira_user.get("accountId")
            email = (jira_user.get("emailAddress") or "").strip().lower()
            if not account_id:
                continue
            user = User.objects.filter(email=email).first() if email else None
            if user:
                self.jira_user_to_plane[account_id] = user.id
                WorkspaceMember.objects.get_or_create(
                    workspace=self.workspace, member=user, defaults={"role": MEMBER_ROLE}
                )
                ProjectMember.objects.get_or_create(
                    project=self.project, member=user, defaults={"role": MEMBER_ROLE}
                )
                self.report["members"] += 1
            elif email and self.user_import == "invite":
                WorkspaceMemberInvite.objects.get_or_create(
                    workspace=self.workspace,
                    email=email,
                    defaults={"token": uuid4().hex, "role": MEMBER_ROLE},
                )
                self.report["invited"] += 1

    # -- states ------------------------------------------------------------
    def _import_states(self):
        try:
            status_types = self.client.project_statuses(self.project_key)
        except Exception as exc:
            self._record_error(f"states: {exc}")
            return
        seen = {}
        for issue_type in status_types:
            for status in issue_type.get("statuses", []):
                seen[status["id"]] = status

        for status_id, status in seen.items():
            name = status["name"]
            mapped_id = self.state_map.get(status_id) or self.state_map.get(name)
            if mapped_id:
                state = State.all_state_objects.filter(pk=mapped_id, project=self.project).first()
                if state:
                    self.plane_states[name.lower()] = state
                    continue
            if not self.auto_create_states:
                continue
            group = map_status_group((status.get("statusCategory") or {}).get("key"), name)
            state, created = State.objects.get_or_create(
                project=self.project,
                name=name,
                defaults={
                    "workspace": self.workspace,
                    "group": group,
                    "color": "#60646C",
                    "external_source": EXTERNAL_SOURCE,
                    "external_id": status_id,
                },
            )
            self.plane_states[name.lower()] = state
            if created:
                self.report["states"] += 1

    # -- labels / components ----------------------------------------------
    def _get_label(self, name):
        if name in self.plane_labels:
            return self.plane_labels[name]
        label, created = Label.objects.get_or_create(
            project=self.project,
            name=name,
            defaults={
                "workspace": self.workspace,
                "external_source": EXTERNAL_SOURCE,
                "external_id": name,
            },
        )
        self.plane_labels[name] = label
        if created:
            self.report["labels"] += 1
        return label

    def _import_components(self):
        for component in self.jira_project.get("components", []) or []:
            name = component.get("name")
            if not name:
                continue
            module, created = Module.objects.get_or_create(
                project=self.project,
                name=name,
                defaults={
                    "workspace": self.workspace,
                    "external_source": EXTERNAL_SOURCE,
                    "external_id": str(component.get("id")),
                },
            )
            self.plane_modules[name] = module
            if created:
                self.report["modules"] += 1

    # -- cycles (sprints) --------------------------------------------------
    def _import_cycles(self):
        sprint_map = {}
        try:
            sprints = self.client.sprints(self.board_id)
        except Exception as exc:
            self._record_error(f"sprints: {exc}")
            return sprint_map
        for sprint in sprints:
            sprint_id = sprint.get("id")
            cycle = Cycle.objects.filter(
                project=self.project, external_source=EXTERNAL_SOURCE, external_id=str(sprint_id)
            ).first()
            if not cycle:
                cycle = Cycle(
                    project=self.project,
                    workspace=self.workspace,
                    name=(sprint.get("name") or f"Sprint {sprint_id}")[:255],
                    owned_by_id=self.initiator_id,
                    start_date=parse_datetime(sprint.get("startDate")) if sprint.get("startDate") else None,
                    end_date=parse_datetime(sprint.get("endDate")) if sprint.get("endDate") else None,
                    external_source=EXTERNAL_SOURCE,
                    external_id=str(sprint_id),
                )
                cycle.save(created_by_id=self.initiator_id)
                self.report["cycles"] += 1
            sprint_map[sprint_id] = cycle
        return sprint_map

    # -- issue types -------------------------------------------------------
    def _get_issue_type(self, name, is_epic):
        if not name:
            return None
        if name in self.plane_issue_types:
            return self.plane_issue_types[name]
        # Reuse an existing same-named type for this project (e.g. the seeded
        # Task/Epic, or one from a prior import) before creating a new one.
        issue_type = (
            IssueType.objects.filter(
                workspace=self.workspace, name__iexact=name, project_issue_types__project=self.project
            ).first()
            or IssueType.objects.filter(
                workspace=self.workspace,
                external_source=EXTERNAL_SOURCE,
                external_id=name,
                project_issue_types__project=self.project,
            ).first()
        )
        if not issue_type:
            issue_type = IssueType.objects.create(
                workspace=self.workspace,
                name=name,
                is_epic=is_epic,
                external_source=EXTERNAL_SOURCE,
                external_id=name,
            )
            ProjectIssueType.objects.create(
                project=self.project, issue_type=issue_type, level=1 if is_epic else 0
            )
        self.plane_issue_types[name] = issue_type
        return issue_type

    # -- issues ------------------------------------------------------------
    def _import_issues(self):
        request_fields = list(DEFAULT_ISSUE_FIELDS)
        if self.epic_link_field:
            request_fields.append(self.epic_link_field)
        request_fields.extend(spec["field_id"] for spec in self.resolved_custom_fields)
        request_fields.extend(self.label_field_ids)
        # Story points feed the native estimate, so keep requesting them even
        # though they are no longer a custom field in that mode.
        if self.use_story_points_estimate and self.story_points_field_id not in request_fields:
            request_fields.append(self.story_points_field_id)
        max_issues = self.limits.get("max_issues")
        count = 0
        try:
            # Option A: pull the board's issues (honours the board filter) rather
            # than the whole Jira project.
            for jira_issue in self.client.board_issues(self.board_id, fields=request_fields):
                try:
                    self._create_issue(jira_issue)
                except Exception as exc:
                    self._record_error(f"issue {jira_issue.get('key')}: {exc}")
                count += 1
                if max_issues and count >= max_issues:
                    break
        except Exception as exc:
            self._record_error(f"issues: {exc}")

    def _create_issue(self, jira_issue):
        key = jira_issue["key"]
        fields = jira_issue.get("fields", {}) or {}
        rendered = jira_issue.get("renderedFields", {}) or {}
        self._fields_by_key[key] = fields

        status_name = (fields.get("status") or {}).get("name", "")
        state = self.plane_states.get(status_name.lower())
        priority_name = (fields.get("priority") or {}).get("name")
        priority = self.priority_map.get(priority_name) or map_priority(priority_name)
        reporter = fields.get("reporter") or fields.get("creator") or {}
        reporter_uid = self.jira_user_to_plane.get(reporter.get("accountId"))
        description_html = rendered.get("description") or "<p></p>"
        name = (fields.get("summary") or key)[:255]
        due_date = parse_date(fields.get("duedate")) if fields.get("duedate") else None
        issue_type_field = fields.get("issuetype") or {}

        issue = Issue.all_objects.filter(
            project=self.project, external_source=EXTERNAL_SOURCE, external_id=key
        ).first()
        if issue:
            issue.name = name
            issue.description_html = description_html
            issue.priority = priority
            if state:
                issue.state = state
            if due_date:
                issue.target_date = due_date
            if self.project.is_issue_type_enabled:
                issue.type = self._get_issue_type(
                    issue_type_field.get("name"), issue_type_field.get("name") == "Epic"
                )
            issue.save()
        else:
            issue = Issue(
                project=self.project,
                workspace=self.workspace,
                name=name,
                description_html=description_html,
                priority=priority,
                target_date=due_date,
                external_source=EXTERNAL_SOURCE,
                external_id=key,
            )
            if state:
                issue.state = state
            if self.project.is_issue_type_enabled:
                issue.type = self._get_issue_type(
                    issue_type_field.get("name"), issue_type_field.get("name") == "Epic"
                )
            issue.save(created_by_id=reporter_uid or self.initiator_id)
            self.report["work_items"] += 1

        self.issue_by_key[key] = issue

        # Sub-tasks (and team-managed children) carry `parent`; classic stories
        # link to their epic via the Epic Link custom field instead.
        parent = fields.get("parent")
        if parent and parent.get("key"):
            self._parent_keys[key] = parent.get("key")
        elif self.epic_link_field:
            epic_key = fields.get(self.epic_link_field)
            # Epic Link is the epic's issue key (a string); guard against odd
            # payload shapes and self-references.
            if isinstance(epic_key, str) and epic_key and epic_key != key:
                self._parent_keys[key] = epic_key

        assignee = fields.get("assignee") or {}
        assignee_uid = self.jira_user_to_plane.get(assignee.get("accountId"))
        if assignee_uid:
            IssueAssignee.objects.get_or_create(
                issue=issue, assignee_id=assignee_uid, defaults={"project": self.project}
            )

        for label_name in fields.get("labels", []) or []:
            label = self._get_label(label_name)
            IssueLabel.objects.get_or_create(issue=issue, label=label, defaults={"project": self.project})

        for component in fields.get("components", []) or []:
            module = self.plane_modules.get(component.get("name"))
            if module:
                ModuleIssue.objects.get_or_create(issue=issue, module=module, defaults={"project": self.project})

        # Jira "labels"-type custom fields (Product, Client) -> Plane labels.
        for field_id in self.label_field_ids:
            for label_name in fields.get(field_id) or []:
                if not isinstance(label_name, str) or not label_name:
                    continue
                label = self._get_label(label_name)
                IssueLabel.objects.get_or_create(issue=issue, label=label, defaults={"project": self.project})

        # Jira custom fields (Story Points, Change Impact, ...) -> work-item properties.
        if self.project.is_issue_type_enabled and getattr(issue, "type_id", None):
            self._import_issue_custom_fields(issue, fields)

        # Story points are collected for the native estimate (set in a later phase).
        if self.use_story_points_estimate and self.story_points_field_id:
            sp = fields.get(self.story_points_field_id)
            if sp is not None:
                try:
                    self._story_points_by_issue[issue.id] = float(sp)
                except (TypeError, ValueError):
                    pass

    # -- estimates (story points) ------------------------------------------
    def _import_estimates(self):
        values = sorted({v for v in self._story_points_by_issue.values() if v is not None})
        if not values:
            return

        def fmt(value):
            return str(int(value)) if float(value).is_integer() else str(value)

        try:
            estimate, _ = Estimate.objects.get_or_create(
                project=self.project,
                name="Story Points",
                defaults={"workspace": self.workspace, "type": "points", "last_used": True},
            )
            point_by_value = {}
            for index, value in enumerate(values):
                point, created = EstimatePoint.objects.get_or_create(
                    estimate=estimate,
                    value=fmt(value),
                    defaults={"project": self.project, "workspace": self.workspace, "key": index},
                )
                point_by_value[value] = point
                if created:
                    self.report["estimates"] += 1
            # Make this the project's sole active estimate. The UI resolves the
            # active estimate as the one flagged last_used, so a second flagged
            # estimate (e.g. a default created in the UI) would shadow ours and
            # the issues' points would map to nothing.
            Estimate.objects.filter(project=self.project).exclude(id=estimate.id).update(last_used=False)
            if not estimate.last_used:
                estimate.last_used = True
                estimate.save(update_fields=["last_used"])
            if self.project.estimate_id != estimate.id:
                self.project.estimate = estimate
                self.project.save(update_fields=["estimate"])
            # Pin each issue to its point.
            for issue_id, value in self._story_points_by_issue.items():
                point = point_by_value.get(value)
                if point:
                    Issue.all_objects.filter(pk=issue_id).update(estimate_point=point)
                    self.report["estimated_items"] += 1
        except Exception as exc:
            self._record_error(f"estimates: {exc}")

    def resync_estimates(self):
        """Reconcile native estimates on an already-imported project.

        Repeatable, lightweight alternative to a full re-import: re-pull each
        existing issue's current story points keyed by Jira key (cursor-paginated
        ``issuekey in (...)`` search, which can't skip like board offset paging),
        (re)assign estimate points, and clear estimates for issues that lost their
        story points in Jira. Caller must supply a fresh client/token.
        """
        self._resolve_board()
        self._ensure_project()
        self._detect_estimation()
        if not (self.use_story_points_estimate and self.story_points_field_id):
            return self.report

        issues = {
            issue.external_id: issue
            for issue in Issue.all_objects.filter(
                project=self.project, external_source=EXTERNAL_SOURCE, deleted_at__isnull=True
            )
        }
        keys = list(issues.keys())
        for start in range(0, len(keys), 100):
            batch = keys[start : start + 100]
            jql = "issuekey in (" + ",".join(batch) + ")"
            try:
                for jira_issue in self.client.search_issues(jql, fields=[self.story_points_field_id], expand=""):
                    issue = issues.get(jira_issue.get("key"))
                    sp = (jira_issue.get("fields") or {}).get(self.story_points_field_id)
                    if issue and sp is not None:
                        try:
                            self._story_points_by_issue[issue.id] = float(sp)
                        except (TypeError, ValueError):
                            pass
            except Exception as exc:
                self._record_error(f"estimate resync: {exc}")

        self.issue_by_key = issues
        self._import_estimates()
        # Clear estimates for issues no longer pointed in Jira (true sync).
        estimated_ids = set(self._story_points_by_issue.keys())
        Issue.all_objects.filter(project=self.project, estimate_point__isnull=False).exclude(
            id__in=estimated_ids
        ).update(estimate_point=None)
        return self.report

    # -- custom fields -----------------------------------------------------
    def _get_property(self, issue_type, spec):
        cache_key = (issue_type.id, spec["field_id"])
        if cache_key in self.plane_properties:
            return self.plane_properties[cache_key]
        prop, created = IssueProperty.objects.get_or_create(
            issue_type=issue_type,
            external_source=EXTERNAL_SOURCE,
            external_id=spec["field_id"],
            defaults={
                "project": self.project,
                "workspace": self.workspace,
                "name": spec["name"],
                "display_name": spec["name"],
                "property_type": spec["type"],
                "is_multi": bool(spec.get("multi")),
                "is_active": True,
            },
        )
        self.plane_properties[cache_key] = prop
        if created:
            self.report["properties"] += 1
        return prop

    def _get_property_option(self, prop, value_name, ext_id=None):
        cache_key = (prop.id, str(value_name).strip().lower())
        if cache_key in self.property_options:
            return self.property_options[cache_key]
        option, _ = IssuePropertyOption.objects.get_or_create(
            property=prop,
            name=str(value_name)[:255],
            defaults={
                "project": self.project,
                "workspace": self.workspace,
                "external_source": EXTERNAL_SOURCE,
                "external_id": str(ext_id or value_name)[:255],
            },
        )
        self.property_options[cache_key] = option
        return option

    def _import_issue_custom_fields(self, issue, fields):
        issue_type = issue.type
        for spec in self.resolved_custom_fields:
            raw = fields.get(spec["field_id"])
            if raw in (None, "", [], {}):
                continue
            try:
                prop = self._get_property(issue_type, spec)
                if spec["type"] == "DECIMAL":
                    IssuePropertyValue.objects.update_or_create(
                        issue=issue,
                        property=prop,
                        external_id=spec["field_id"],
                        defaults={
                            "project": self.project,
                            "value_decimal": float(raw),
                            "external_source": EXTERNAL_SOURCE,
                        },
                    )
                    self.report["property_values"] += 1
                elif spec["type"] == "OPTION":
                    values = raw if isinstance(raw, list) else [raw]
                    for value in values:
                        name = value.get("value") if isinstance(value, dict) else value
                        if not name:
                            continue
                        ext = value.get("id") if isinstance(value, dict) else None
                        option = self._get_property_option(prop, name, ext)
                        IssuePropertyValue.objects.update_or_create(
                            issue=issue,
                            property=prop,
                            external_id=f"{spec['field_id']}:{option.external_id}",
                            defaults={
                                "project": self.project,
                                "value_option": option,
                                "external_source": EXTERNAL_SOURCE,
                            },
                        )
                        self.report["property_values"] += 1
                else:  # TEXT / URL fallback
                    IssuePropertyValue.objects.update_or_create(
                        issue=issue,
                        property=prop,
                        external_id=spec["field_id"],
                        defaults={
                            "project": self.project,
                            "value_text": str(raw),
                            "external_source": EXTERNAL_SOURCE,
                        },
                    )
                    self.report["property_values"] += 1
            except Exception as exc:
                self._record_error(f"custom field {spec['name']} on {issue.external_id}: {exc}")

    def _link_parents(self):
        for child_key, parent_key in self._parent_keys.items():
            child = self.issue_by_key.get(child_key)
            parent = self.issue_by_key.get(parent_key)
            if child and parent and child.id != parent.id and child.parent_id != parent.id:
                child.parent = parent
                try:
                    child.save()
                except Exception as exc:
                    self._record_error(f"parent {child_key}->{parent_key}: {exc}")

    # -- comments ----------------------------------------------------------
    def _import_comments(self):
        for key, issue in self.issue_by_key.items():
            try:
                for comment in self.client.issue_comments(key):
                    comment_id = str(comment.get("id"))
                    if IssueComment.objects.filter(
                        issue=issue, external_source=EXTERNAL_SOURCE, external_id=comment_id
                    ).exists():
                        continue
                    author = comment.get("author") or {}
                    actor_uid = self.jira_user_to_plane.get(author.get("accountId"))
                    issue_comment = IssueComment(
                        issue=issue,
                        project=self.project,
                        workspace=self.workspace,
                        comment_html=comment.get("renderedBody") or "<p></p>",
                        actor_id=actor_uid,
                        external_source=EXTERNAL_SOURCE,
                        external_id=comment_id,
                    )
                    issue_comment.save(created_by_id=actor_uid or self.initiator_id)
                    self.report["comments"] += 1
            except Exception as exc:
                self._record_error(f"comments {key}: {exc}")

    # -- attachments (downloaded into Plane storage) ----------------------
    def _import_attachments(self):
        from django.conf import settings

        max_bytes = self.limits.get("max_attachment_bytes") or getattr(settings, "FILE_SIZE_LIMIT", 5 * 1024 * 1024)
        storage = None
        for key, issue in self.issue_by_key.items():
            for attachment in self._fields_by_key.get(key, {}).get("attachment", []) or []:
                url = attachment.get("content")
                jira_att_id = str(attachment.get("id") or "")
                if not url or not jira_att_id:
                    continue
                # Idempotent: skip attachments already pulled in a prior run.
                if FileAsset.objects.filter(
                    issue=issue, external_source=EXTERNAL_SOURCE, external_id=jira_att_id
                ).exists():
                    continue
                filename = attachment.get("filename") or "attachment"
                mime = attachment.get("mimeType") or "application/octet-stream"
                # Skip oversized files (matches Plane's upload limit) instead of
                # pulling arbitrarily large blobs; note it so it isn't silent.
                jira_size = attachment.get("size") or 0
                if jira_size and jira_size > max_bytes:
                    self._record_error(
                        f"attachment {key}/{filename}: skipped, {jira_size} bytes > limit {max_bytes}"
                    )
                    continue
                try:
                    data = self.client.download_attachment(url)
                except Exception as exc:
                    self._record_error(f"attachment {key}/{filename}: {exc}")
                    continue
                if storage is None:
                    storage = S3Storage()
                asset_key = f"{self.workspace.id}/{uuid4().hex}-{filename}"
                if not storage.upload_file(io.BytesIO(data), asset_key, content_type=mime):
                    self._record_error(f"attachment upload failed {key}/{filename}")
                    continue
                FileAsset.objects.create(
                    attributes={"name": filename, "type": mime, "size": len(data)},
                    asset=asset_key,
                    size=len(data),
                    workspace=self.workspace,
                    project=self.project,
                    issue=issue,
                    entity_type=FileAsset.EntityTypeContext.ISSUE_ATTACHMENT,
                    external_source=EXTERNAL_SOURCE,
                    external_id=jira_att_id,
                    is_uploaded=True,
                    created_by_id=self.initiator_id,
                )
                self.report["attachments"] += 1

    # -- links -------------------------------------------------------------
    def _import_links(self):
        for key, issue in self.issue_by_key.items():
            for link in self._fields_by_key.get(key, {}).get("issuelinks", []) or []:
                link_type = link.get("type") or {}
                other = link.get("outwardIssue") or link.get("inwardIssue")
                if not other:
                    continue
                other_issue = self.issue_by_key.get(other.get("key"))
                if not other_issue or other_issue.id == issue.id:
                    continue
                relation_type = map_relation_type(link_type.get("name"))
                _, created = IssueRelation.objects.get_or_create(
                    issue=issue,
                    related_issue=other_issue,
                    defaults={"project": self.project, "relation_type": relation_type},
                )
                if created:
                    self.report["links"] += 1

    # -- sprint membership -------------------------------------------------
    def _assign_sprints(self, sprint_map):
        # Plane surfaces a singular cycle per issue (Issue.cycle_id), so an issue
        # that rode several Jira sprints is pinned to the first we assign.
        assigned = set()
        for sprint_id, cycle in sprint_map.items():
            try:
                for issue_key in self.client.sprint_issue_keys(sprint_id):
                    issue = self.issue_by_key.get(issue_key)
                    if not issue or issue.id in assigned:
                        continue
                    if CycleIssue.objects.filter(issue=issue, deleted_at__isnull=True).exists():
                        assigned.add(issue.id)
                        continue
                    CycleIssue.objects.create(issue=issue, cycle=cycle, project=self.project)
                    assigned.add(issue.id)
            except Exception as exc:
                self._record_error(f"sprint {sprint_id} membership: {exc}")


@shared_task
def jira_import_task(job_id):
    try:
        job = ImportJob.objects.get(pk=job_id)
    except ImportJob.DoesNotExist:
        return

    job.status = "processing"
    job.report = _empty_report()
    job.save(update_fields=["status", "report"])

    def _scrub_credentials(import_job):
        config = import_job.config or {}
        config.pop("token", None)
        import_job.config = config

    try:
        importer = JiraImporter(job)
        report = importer.run()
        job.report = report
        job.status = "completed"
        _scrub_credentials(job)
        job.save(update_fields=["status", "report", "config"])
    except Exception as exc:
        job.status = "failed"
        job.reason = str(exc)[:500]
        _scrub_credentials(job)
        job.save(update_fields=["status", "reason", "config"])
        log_exception(exc)
