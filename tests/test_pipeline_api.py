"""Tests for the Pipeline API."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pytest

from src.api.pipeline_api import PipelineAPI
from src.models.pipeline import PipelineStatus


class TestPipelineAPI:
    """Test pipeline creation and management via the API."""

    def setup_method(self):
        self.api = PipelineAPI()

    def test_create_pipeline(self):
        """Creating a pipeline returns a valid pipeline object."""
        pipeline = self.api.create_pipeline("test", "SELECT id FROM events")
        assert pipeline.name == "test"
        assert pipeline.pipeline_id.startswith("pl_")
        assert pipeline.status == PipelineStatus.CREATED

    def test_create_pipeline_with_job(self):
        """Creating a pipeline also creates an associated job."""
        pipeline = self.api.create_pipeline("test", "SELECT id FROM events")
        assert pipeline.job_id is not None
        job = self.api.get_job(pipeline.job_id)
        assert job is not None
        assert job.config.pipeline_id == pipeline.pipeline_id

    def test_get_program(self):
        """The compiled program is retrievable after pipeline creation."""
        pipeline = self.api.create_pipeline("test", "SELECT id FROM events")
        program = self.api.get_program(pipeline.pipeline_id)
        assert program is not None
        assert len(program.nodes) > 0

    def test_validate_query_valid(self):
        """A valid query passes validation."""
        result = self.api.validate_query("SELECT id FROM events")
        assert result.is_valid

    def test_validate_query_invalid(self):
        """An invalid query fails validation."""
        result = self.api.validate_query("DROP TABLE events")
        assert not result.is_valid

    def test_validate_query_empty_raises(self):
        """An empty query raises ValueError."""
        with pytest.raises(ValueError):
            self.api.validate_query("")

    def test_create_pipeline_invalid_query_raises(self):
        """Creating a pipeline with invalid SQL raises ValueError."""
        with pytest.raises(ValueError):
            self.api.create_pipeline("bad", "NOT VALID SQL")

    def test_list_pipelines(self):
        """List pipelines returns all created pipelines."""
        self.api.create_pipeline("p1", "SELECT a FROM t1")
        self.api.create_pipeline("p2", "SELECT b FROM t2")
        pipelines = self.api.list_pipelines()
        assert len(pipelines) == 2

    def test_update_status(self):
        """Pipeline status can be updated."""
        pipeline = self.api.create_pipeline("test", "SELECT id FROM events")
        self.api.update_pipeline_status(pipeline.pipeline_id, PipelineStatus.RUNNING)
        updated = self.api.get_pipeline(pipeline.pipeline_id)
        assert updated.status == PipelineStatus.RUNNING
