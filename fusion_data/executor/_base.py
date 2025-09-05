"""Base executor and adapter classes for data processing pipelines.

This module provides the foundation for executing data processing stages
across different backends with performance monitoring and lifecycle management.
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Iterator

from nemo_curator.tasks import Task
from nemo_curator.utils.performance_utils import StageTimer

if TYPE_CHECKING:
    from nemo_curator.stages.base import ProcessingStage

logger = logging.getLogger(__name__)


@dataclass
class NodeInfo:
    """Information about a compute node in the execution environment.
    
    Attributes:
        node_id: Unique identifier for the compute node
        pod_name: Name of the pod if running in Kubernetes environment
    """
    
    node_id: str = ""
    pod_name: str = ""


@dataclass
class WorkerMetadata:
    """Metadata about a worker process in the execution environment.
    
    Attributes:
        worker_id: Unique identifier for the worker
        allocation: Resource allocation information (memory, CPU, etc.)
        properties: Additional properties specific to the backend
    """
    
    worker_id: str = ""
    allocation: Any = None
    properties: dict[str, Any] = field(default_factory=dict)


class BaseExecutor(ABC):
    """Abstract base class for pipeline executors.
    
    Executors are responsible for coordinating the execution of processing
    stages across different backends (local, distributed, cloud, etc.).
    
    Attributes:
        config: Configuration dictionary for the executor
    """

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        """Initialize the executor with configuration.
        
        Args:
            config: Optional configuration dictionary
        """
        self.config = config or {}
        logger.info(f"Initialized {self.__class__.__name__} with config: {bool(config)}")

    @abstractmethod
    def execute(
        self, 
        stages: list[ProcessingStage], 
        initial_tasks: list[Task] | None = None
    ) -> None:
        """Execute the processing pipeline.

        Args:
            stages: List of processing stages to execute in sequence
            initial_tasks: Optional list of initial tasks to start with
            
        Raises:
            NotImplementedError: This method must be implemented by subclasses
        """
        pass

    @abstractmethod
    def cleanup(self) -> None:
        """Cleanup the executor."""
        pass

    @abstractmethod
    def validate_stages(self, stages: list[ProcessingStage]) -> None:
        pass

    def __del__(self) -> None:
        self.cleanup()


class BaseStageAdapter:
    """Adapts ProcessingStage to an execution backend, if needed."""

    def __init__(self, stage: "ProcessingStage"):
        self.stage = stage

    def process_batch(self, tasks: list[Task]) -> list[Task]:
        """Process a batch of tasks.

        Args:
            tasks (list[Task]): List of tasks to process

        Returns:
            list[Task]: List of processed tasks
        """
        # Lazy initialize timer if needed
        if not hasattr(self, "_timer") or self._timer is None:
            self._timer = StageTimer(self.stage)

        # Calculate input data size for timer
        input_size = sum(task.num_items for task in tasks)
        # Initialize performance timer for this batch
        self._timer.reinit(input_size)

        with self._timer.time_process(input_size):
            # Use the batch processing logic
            results = self.stage.process_batch(tasks)

        # Log performance stats and add to result tasks
        _, stage_perf_stats = self._timer.log_stats()
        # Consume and attach any custom metrics recorded by the stage during this call
        custom_metrics = self.stage._consume_custom_metrics()
        if custom_metrics:
            stage_perf_stats.custom_metrics.update(custom_metrics)
        for task in results:
            task.add_stage_perf(stage_perf_stats)

        return results

    def setup_on_node(self, node_info: NodeInfo | None = None, worker_metadata: WorkerMetadata | None = None) -> None:
        """Setup the stage on a node.

        Args:
            node_info (NodeInfo, optional): Information about the node
            worker_metadata (WorkerMetadata, optional): Information about the worker
        """
        # Call the underlying stage's setup_on_node method
        # Some backends may provide node/worker info, others may not
        self.stage.setup_on_node(node_info, worker_metadata)

    def setup(self, worker_metadata: WorkerMetadata | None = None) -> None:
        """Setup the stage once per actor.

        Args:
            worker_metadata (WorkerMetadata, optional): Information about the worker
        """
        self.stage.setup(worker_metadata)

    def teardown(self) -> None:
        """Teardown the stage once per actor."""
        self.stage.teardown()
