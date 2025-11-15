import asyncio
import collections
import logging
import os
import re
from typing import Any, Dict, List, Optional, Set, Tuple

import aiofiles
from yarl import URL

logger = logging.getLogger(__name__)


class ResourceDependency:
    """Resource dependency information."""

    def __init__(self, url: URL, resource_type: str, priority: int, dependencies: List[str] = None):
        self._url = url
        self._resource_type = resource_type
        self._priority = priority
        self._dependencies = dependencies or []

    @property
    def url(self) -> URL:
        return self._url

    @property
    def resource_type(self) -> str:
        return self._resource_type

    @property
    def priority(self) -> int:
        return self._priority

    @property
    def dependencies(self) -> List[str]:
        return self._dependencies

    def __str__(self) -> str:
        return f"ResourceDependency(url={self._url}, type={self._resource_type}, priority={self._priority})"


class ResourceDependencyParser:
    """Parse resource dependencies from HTML/CSS/JS files."""

    def __init__(self):
        # Regular expressions for parsing dependencies
        self._html_link_re = re.compile(r'<link[^>]+href=["\']([^"\']+)["\']', re.IGNORECASE)
        self._html_script_re = re.compile(r'<script[^>]+src=["\']([^"\']+)["\']', re.IGNORECASE)
        self._html_img_re = re.compile(r'<img[^>]+src=["\']([^"\']+)["\']', re.IGNORECASE)
        self._css_import_re = re.compile(r'@import\s+["\']([^"\']+)["\']', re.IGNORECASE)
        self._css_url_re = re.compile(r'url\s*\(["\']?([^"\')]+)["\']?\)', re.IGNORECASE)

    async def parse(self, file_path: str, base_url: URL) -> List[ResourceDependency]:
        """Parse dependencies from a file."""
        ext = os.path.splitext(file_path)[1].lower()

        async with aiofiles.open(file_path, "r") as f:
            content = await f.read()

        if ext == ".html":
            return self._parse_html(content, base_url)
        elif ext == ".css":
            return self._parse_css(content, base_url)
        elif ext == ".js":
            return self._parse_js(content, base_url)
        else:
            return []

    def _parse_html(self, content: str, base_url: URL) -> List[ResourceDependency]:
        """Parse HTML content for dependencies."""
        dependencies = []

        # Parse CSS links (high priority)
        for match in self._html_link_re.finditer(content):
            href = match.group(1)
            if not href.startswith("http"):
                url = base_url.join(URL(href))
                dependencies.append(ResourceDependency(url, "css", 1))

        # Parse JavaScript files (medium priority)
        for match in self._html_script_re.finditer(content):
            src = match.group(1)
            if not src.startswith("http"):
                url = base_url.join(URL(src))
                dependencies.append(ResourceDependency(url, "js", 2))

        # Parse images (low priority)
        for match in self._html_img_re.finditer(content):
            src = match.group(1)
            if not src.startswith("http"):
                url = base_url.join(URL(src))
                dependencies.append(ResourceDependency(url, "img", 3))

        return dependencies

    def _parse_css(self, content: str, base_url: URL) -> List[ResourceDependency]:
        """Parse CSS content for dependencies."""
        dependencies = []

        # Parse @import statements
        for match in self._css_import_re.finditer(content):
            href = match.group(1)
            if not href.startswith("http"):
                url = base_url.join(URL(href))
                dependencies.append(ResourceDependency(url, "css", 1))

        # Parse url() references
        for match in self._css_url_re.finditer(content):
            url_str = match.group(1)
            if not url_str.startswith("http"):
                url = base_url.join(URL(url_str))
                dependencies.append(ResourceDependency(url, "resource", 3))

        return dependencies

    def _parse_js(self, content: str, base_url: URL) -> List[ResourceDependency]:
        """Parse JS content for dependencies."""
        # This is a simplified implementation
        # In real-world use cases, you'd use a proper JS parser
        dependencies = []

        # Look for import statements (ES6)
        import_re = re.compile(r'import\s+.*?from\s+["\']([^"\']+)["\']', re.IGNORECASE)
        for match in import_re.finditer(content):
            module = match.group(1)
            if not module.startswith("http"):
                url = base_url.join(URL(module + ".js"))
                dependencies.append(ResourceDependency(url, "js", 2))

        return dependencies


class DynamicResourceScheduler:
    """Dynamic resource scheduler based on HTTP/3 priorities."""

    def __init__(self):
        self._dependency_graph: Dict[str, ResourceDependency] = {}
        self._resource_scores: Dict[str, int] = {}
        self._parser = ResourceDependencyParser()
        self._preload_cache: Set[str] = set()

    async def build_dependency_graph(self, root_file: str, base_url: URL) -> None:
        """Build resource dependency graph."""
        root_deps = await self._parser.parse(root_file, base_url)
        
        # Add root dependencies to graph
        for dep in root_deps:
            self._add_to_graph(dep)

            # Recursively parse dependencies
            for child_dep in await self._parser.parse(dep.url.path, dep.url):
                self._add_to_graph(child_dep)

        # Calculate resource scores based on priority and dependencies
        self._calculate_resource_scores()

    def _add_to_graph(self, dependency: ResourceDependency) -> None:
        """Add a resource dependency to the graph."""
        url_str = str(dependency.url)
        if url_str not in self._dependency_graph:
            self._dependency_graph[url_str] = dependency

    def _calculate_resource_scores(self) -> None:
        """Calculate scores for each resource based on priority and dependencies."""
        # Simple scoring: higher priority resources get lower scores (more important)
        for url, dep in self._dependency_graph.items():
            score = dep.priority
            # Add penalties for dependencies
            for dep_url in dep.dependencies:
                if dep_url in self._dependency_graph:
                    score += self._dependency_graph[dep_url].priority / 10
            self._resource_scores[url] = score

    def get_resource_priority(self, resource_url: str) -> int:
        """Get priority for a resource."""
        if resource_url in self._resource_scores:
            # Convert score to priority (1-7, 1 is highest)
            return max(1, min(7, round(self._resource_scores[resource_url])))
        return 7  # Default to lowest priority

    async def preload_resources(self, client_info: Dict[str, Any]) -> List[str]:
        """Determine which resources to preload based on client info."""
        # This is a simplified implementation
        # In real-world use cases, you'd use machine learning to predict preload resources
        preload_list = []

        # Sort resources by score (ascending - more important first)
        sorted_resources = sorted(self._resource_scores.items(), key=lambda x: x[1])

        # Preload top N resources
        for url, score in sorted_resources[:5]:  # Preload top 5 resources
            if url not in self._preload_cache:
                preload_list.append(url)
                self._preload_cache.add(url)

        return preload_list

    def update_priority(self, resource_url: str, new_priority: int) -> None:
        """Update the priority of a resource based on client feedback."""
        if resource_url in self._dependency_graph:
            self._dependency_graph[resource_url]._priority = new_priority
            # Recalculate scores
            self._calculate_resource_scores()


class HTTP3ResourceSchedulerMiddleware:
    """Middleware that implements HTTP/3 resource scheduling."""

    def __init__(self, scheduler: DynamicResourceScheduler):
        self._scheduler = scheduler

    async def __call__(self, request, handler):
        """Handle a request and apply resource scheduling."""
        # Check if this is an HTTP/3 request
        if request.version != (3, 0):
            return await handler(request)

        # Build dependency graph for the requested resource
        if request.path.endswith(".html"):
            # This is a simplified implementation
            # In real-world use cases, you'd have a mapping between URL paths and file paths
            file_path = "." + request.path
            base_url = URL.build(scheme=request.scheme, host=request.host)
            await self._scheduler.build_dependency_graph(file_path, base_url)

        # Get resource priority
        resource_url = str(request.url)
        priority = self._scheduler.get_resource_priority(resource_url)

        # Set HTTP/3 priority header
        request.headers["X-HTTP3-Priority"] = str(priority)

        # Determine preload resources
        preload_resources = await self._scheduler.preload_resources({
            "user_agent": request.headers.get("User-Agent", ""),
            "path": request.path,
            "referer": request.headers.get("Referer", ""),
        })

        # Set Link header for preload
        if preload_resources:
            link_headers = []
            for url in preload_resources:
                link_headers.append(f"<{url}>; rel=preload")
            request.headers["Link"] = ", ".join(link_headers)

        # Proceed with request handling
        response = await handler(request)

        # Update priority based on response
        if hasattr(response, "headers") and "X-Priority-Update" in response.headers:
            try:
                new_priority = int(response.headers["X-Priority-Update"])
                self._scheduler.update_priority(resource_url, new_priority)
            except ValueError:
                pass

        return response


class HTTP3DynamicPriorityExtension:
    """Extension that adds HTTP/3 dynamic priority support to aiohttp."""

    def __init__(self, app):
        self._app = app
        self._scheduler = DynamicResourceScheduler()
        self._middleware = HTTP3ResourceSchedulerMiddleware(self._scheduler)

        # Initialize the middleware
        self._app.middlewares.append(self._middleware)

    @property
    def scheduler(self) -> DynamicResourceScheduler:
        return self._scheduler

    def update_priority_rules(self, rules: Dict[str, int]) -> None:
        """Update priority rules."""
        for url_pattern, priority in rules.items():
            # This is a simplified implementation
            # In real-world use cases, you'd use proper URL pattern matching
            pass