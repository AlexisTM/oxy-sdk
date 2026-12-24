# SPDX-License-Identifier: MIT
"""A wheel that carries liboxy_link.so is for one platform, and for every Python on it."""

import os

from setuptools import setup
from setuptools.command.bdist_wheel import bdist_wheel

WITH_LIBRARY = os.path.exists(os.path.join(os.path.dirname(os.path.abspath(__file__)), "oxy_link", "liboxy_link.so"))


class Wheel(bdist_wheel):
    def finalize_options(self):
        super().finalize_options()
        self.root_is_pure = not WITH_LIBRARY

    def get_tag(self):
        python, abi, platform = super().get_tag()
        return ("py3", "none", platform) if WITH_LIBRARY else (python, abi, platform)


setup(cmdclass={"bdist_wheel": Wheel})
