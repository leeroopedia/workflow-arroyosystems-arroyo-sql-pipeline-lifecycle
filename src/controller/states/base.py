"""
Base state interface for the controller state machine.

Mirrors Arroyo's State trait (crates/arroyo-controller/src/states/mod.rs)
which defines the ``name()`` and ``next()`` methods that all states must
implement. Each state is responsible for performing its work and returning
a transition to the next state.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING, Any, Optional

if TYPE_CHECKING:
    from src.controller.job_context import JobContext


class TransitionType(str, Enum):
    """Type of state transition."""

    ADVANCE = "advance"
    STOP = "stop"
    ERROR = "error"


@dataclass
class StateTransition:
    """
    Result of a state's ``next()`` method, indicating the next state.

    Attributes:
        transition_type: Whether to advance, stop, or report an error.
        next_state: The next state to transition to (if advancing).
        message: Optional message describing the transition.
    """

    transition_type: TransitionType
    next_state: Optional[State] = None
    message: str = ""

    @staticmethod
    def advance(current: State, next_state: State, message: str = "") -> StateTransition:
        """Create an advance transition to the next state."""
        return StateTransition(
            transition_type=TransitionType.ADVANCE,
            next_state=next_state,
            message=message or f"{current.name} -> {next_state.name}",
        )

    @staticmethod
    def stop(message: str = "Pipeline stopped") -> StateTransition:
        """Create a stop transition."""
        return StateTransition(
            transition_type=TransitionType.STOP,
            message=message,
        )

    @staticmethod
    def error(message: str) -> StateTransition:
        """Create an error transition."""
        return StateTransition(
            transition_type=TransitionType.ERROR,
            message=message,
        )


class State(ABC):
    """
    Abstract base class for controller states.

    Each state in the pipeline lifecycle implements this interface.
    The ``next()`` method performs the state's work and returns a
    ``StateTransition`` indicating what to do next.
    """

    @property
    @abstractmethod
    def name(self) -> str:
        """Return the name of this state."""
        ...

    @abstractmethod
    def next(self, ctx: JobContext) -> StateTransition:
        """
        Execute this state's logic and return a transition.

        Args:
            ctx: The job context with pipeline state, workers, and config.

        Returns:
            A StateTransition indicating the next state.
        """
        ...
