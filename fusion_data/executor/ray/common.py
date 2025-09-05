import uuid
import time
from enum import Enum
from typing import TYPE_CHECKING

import ray
from loguru import logger
from raft_dask.common.nccl import nccl

from fusion_data.executor._base import NodeInfo, WorkerMetadata

if TYPE_CHECKING:
    from nemo_curator.stages.base import ProcessingStage

class NCCLCommon:
    """Common utilities for NCCL."""

    def __init__(self, verbose: bool = False):
        self.session_id = uuid.uuid4().bytes
        self.nccl_initialized = False
        self.verbose = verbose
        if verbose:
            logger.debug("Initializing nccl common!")

    def init_nccl(self) -> None:
        self.unique_id = nccl.get_unique_id()
        self.nccl_initialized = True
        if self.verbose:
            logger.debug("NCCL initialized!")

    def __del__(self) -> None:
        if self.nccl_initialized:
            self.nccl_initialized = False


def setup_on_node_before_execution(stages: list["ProcessingStage"]) -> None:
    """Execute setup on node for a stage."""
    from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

    ray_tasks = []
    for node in ray.nodes():
        node_id = node["NodeID"]
        node_info = NodeInfo(node_id=node_id)
        worker_metadata = WorkerMetadata(worker_id="", allocation=None)
        logger.info(f"Executing setup on node {node_id} for {len(stages)} stages")
        for stage in stages:
            ray_tasks.append(
                _setup_stage_on_node.options(
                    num_cpus=stage.resources.cpus if stage.resources is not None else 1,
                    num_gpus=stage.resources.gpus if stage.resources is not None else 0,
                    scheduling_strategy=NodeAffinitySchedulingStrategy(node_id=node_id, soft=False),
                ).remote(stage, node_info, worker_metadata)
            )
    ray.get(ray_tasks)


@ray.remote
def _setup_stage_on_node(
    stage: "ProcessingStage", 
    node_info: NodeInfo, 
    worker_metadata: WorkerMetadata
) -> None:
    """Remote function to setup a stage on a specific Ray node.
    
    Args:
        stage: The processing stage to setup
        node_info: Information about the target node
        worker_metadata: Worker metadata for the setup
    """
    try:
        logger.debug(f"Setting up stage {stage.__class__.__name__} on node {node_info.node_id}")
        # Create adapter and setup the stage
        from fusion_data.executor._base import BaseStageAdapter
        adapter = BaseStageAdapter(stage)
        adapter.setup_on_node(node_info, worker_metadata)
        logger.debug(f"Stage setup completed on node {node_info.node_id}")
    except Exception as e:
        logger.error(f"Failed to setup stage {stage.__class__.__name__} on node {node_info.node_id}: {e}")
        raise