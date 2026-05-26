"""Checkpoint management utilities"""

import os
import shutil
from pathlib import Path
import logging

logger = logging.getLogger(__name__)


class CheckpointManager:
    """Manage streaming checkpoints"""
    
    @staticmethod
    def create_checkpoint_path(checkpoint_path: str) -> None:
        """Create checkpoint directory
        
        Args:
            checkpoint_path: Path to checkpoint directory
        """
        Path(checkpoint_path).mkdir(parents=True, exist_ok=True)
        logger.info(f"Checkpoint directory created/verified: {checkpoint_path}")
    
    @staticmethod
    def checkpoint_exists(checkpoint_path: str) -> bool:
        """Check if checkpoint exists
        
        Args:
            checkpoint_path: Path to checkpoint
            
        Returns:
            True if checkpoint exists, False otherwise
        """
        return Path(checkpoint_path).exists()
    
    @staticmethod
    def delete_checkpoint(checkpoint_path: str) -> None:
        """Delete checkpoint directory
        
        Args:
            checkpoint_path: Path to checkpoint
        """
        if Path(checkpoint_path).exists():
            shutil.rmtree(checkpoint_path)
            logger.info(f"Checkpoint deleted: {checkpoint_path}")
    
    @staticmethod
    def list_checkpoints(parent_path: str) -> list:
        """List all checkpoints in parent directory
        
        Args:
            parent_path: Parent directory path
            
        Returns:
            List of checkpoint directories
        """
        path = Path(parent_path)
        if not path.exists():
            return []
        
        checkpoints = [d.name for d in path.iterdir() if d.is_dir()]
        logger.info(f"Found {len(checkpoints)} checkpoints in {parent_path}")
        return checkpoints
