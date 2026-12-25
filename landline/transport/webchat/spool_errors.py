"""Leaf: the spool rejection exception, shared by ``spool`` and ``spool_media`` without a cycle."""


class SpoolRejected(Exception):
    """A spool file that must leave the spool; ``args[0]`` is a fixed label (never content)."""
