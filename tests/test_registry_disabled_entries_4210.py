"""Regression tests for disabled entries leak in registry listings (#4210)."""
import pytest
from src.agent.registry import AgentRegistry, AgentStatus


class TestDisabledEntriesExclusion4210:
    """Disabled/terminated agents must not appear in default listings."""

    def setup_method(self):
        self.registry = AgentRegistry()

    def test_list_excludes_disabled_by_default(self):
        a1 = self.registry.register("active-agent", "worker.processor")
        a2 = self.registry.register("disabled-agent", "worker.processor")
        self.registry.update_status(a2, AgentStatus.DISABLED)
        listed = self.registry.list()
        assert len(listed) == 1
        assert listed[0]["id"] == a1

    def test_list_excludes_terminated_by_default(self):
        a1 = self.registry.register("active-agent", "worker.processor")
        a2 = self.registry.register("dead-agent", "worker.processor")
        self.registry.update_status(a2, AgentStatus.TERMINATED)
        listed = self.registry.list()
        assert len(listed) == 1
        assert listed[0]["id"] == a1

    def test_list_includes_disabled_when_flag_set(self):
        a1 = self.registry.register("active-agent", "worker.processor")
        a2 = self.registry.register("disabled-agent", "worker.processor")
        self.registry.update_status(a2, AgentStatus.DISABLED)
        listed = self.registry.list(include_disabled=True)
        assert len(listed) == 2

    def test_list_with_explicit_status_filter_overrides_default(self):
        a1 = self.registry.register("active-agent", "worker.processor")
        a2 = self.registry.register("disabled-agent", "worker.processor")
        self.registry.update_status(a2, AgentStatus.DISABLED)
        # Explicit status=DISABLED should return disabled agents
        disabled_only = self.registry.list(status=AgentStatus.DISABLED)
        assert len(disabled_only) == 1
        assert disabled_only[0]["id"] == a2

    def test_list_group_excludes_disabled(self):
        a1 = self.registry.register("active-agent", "worker.processor")
        a2 = self.registry.register("disabled-agent", "worker.processor")
        self.registry.update_status(a2, AgentStatus.DISABLED)
        workers = self.registry.list(group="worker")
        assert len(workers) == 1

    def test_count_excludes_disabled_by_default(self):
        self.registry.register("active-agent", "worker.processor")
        a2 = self.registry.register("disabled-agent", "worker.processor")
        self.registry.update_status(a2, AgentStatus.DISABLED)
        a3 = self.registry.register("dead-agent", "worker.analyzer")
        self.registry.update_status(a3, AgentStatus.TERMINATED)
        assert self.registry.count() == 1

    def test_count_includes_disabled_when_flag_set(self):
        self.registry.register("active-agent", "worker.processor")
        a2 = self.registry.register("disabled-agent", "worker.processor")
        self.registry.update_status(a2, AgentStatus.DISABLED)
        assert self.registry.count(include_disabled=True) == 2

    def test_disable_method(self):
        agent_id = self.registry.register("test-agent", "worker.processor")
        assert self.registry.disable(agent_id) is True
        agent = self.registry.get(agent_id)
        assert agent["status"] == "disabled"

    def test_disable_nonexistent(self):
        assert self.registry.disable("nonexistent") is False

    def test_all_active_agents_appear_in_list(self):
        a1 = self.registry.register("agent-1", "worker.processor")
        a2 = self.registry.register("agent-2", "worker.analyzer")
        a3 = self.registry.register("agent-3", "monitor.watcher")
        listed = self.registry.list()
        ids = {a["id"] for a in listed}
        assert ids == {a1, a2, a3}

    def test_mixed_statuses(self):
        a1 = self.registry.register("pending-agent", "worker.processor")
        a2 = self.registry.register("running-agent", "worker.processor")
        a3 = self.registry.register("failed-agent", "worker.processor")
        a4 = self.registry.register("disabled-agent", "worker.processor")
        a5 = self.registry.register("terminated-agent", "worker.processor")
        self.registry.update_status(a2, AgentStatus.RUNNING)
        self.registry.update_status(a3, AgentStatus.FAILED)
        self.registry.update_status(a4, AgentStatus.DISABLED)
        self.registry.update_status(a5, AgentStatus.TERMINATED)
        listed = self.registry.list()
        ids = {a["id"] for a in listed}
        assert a4 not in ids  # disabled excluded
        assert a5 not in ids  # terminated excluded
        assert a1 in ids
        assert a2 in ids
        assert a3 in ids
