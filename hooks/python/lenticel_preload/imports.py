"""Changes a library once the program imports it, if it ever does."""

import importlib.machinery
import sys


def after_import(name: str, change) -> None:
    """Calls `change` with the module `name` right after it was loaded."""

    class Loader:
        def __init__(self, loader):
            self._loader = loader

        def create_module(self, spec):
            return self._loader.create_module(spec)

        def exec_module(self, module):
            self._loader.exec_module(module)
            change(module)

        def __getattr__(self, attribute):
            return getattr(self._loader, attribute)

    class Finder:
        @staticmethod
        def find_spec(asked, path=None, target=None):
            if asked != name:
                return None
            spec = importlib.machinery.PathFinder.find_spec(asked, path, target)
            if spec is not None and spec.loader is not None:
                spec.loader = Loader(spec.loader)
            return spec

    sys.meta_path.insert(0, Finder)
