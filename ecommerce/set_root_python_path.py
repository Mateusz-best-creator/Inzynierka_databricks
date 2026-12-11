# Databricks notebook source
import os
import sys


def get_project_root_directory(path: str) -> str:
    """Finds the parent directory of the innermost ecommerce package folder.

    Args:
        path: Databricks notebook workspace path.

    Returns:
        Parent directory path containing the innermost ecommerce folder.

    Raises:
        Exception: If the ecommerce folder is not found in path.
    """
    folders = path.split(os.sep)
    root_directory = "ecommerce"

    if root_directory in folders:
        # Use the last occurrence so .bundle/ecommerce does not shadow files/ecommerce
        root_index = len(folders) - 1 - folders[::-1].index(root_directory)
        return os.sep.join(folders[:root_index])

    raise Exception(f"Root directory {root_directory} not found in path {path}")


# COMMAND ----------

current_notebook_path = (
    dbutils.notebook.entry_point.getDbutils()
    .notebook()
    .getContext()
    .notebookPath()
    .get()
)
root_directory = get_project_root_directory(current_notebook_path)

if not root_directory.startswith("/Workspace"):
    root_directory = "/Workspace" + root_directory

if root_directory not in sys.path:
    sys.path.insert(0, root_directory)
