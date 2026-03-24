#!/usr/bin/env python3
import heapq
import os
import sys
import tempfile
import urllib.request
from collections import defaultdict


CHUNK_SIZE = 1_000_000
ANOMALY_LOG_FILE = "revenue_leakage_anomalies.log"


def parse_line(raw_line):
    line = raw_line.rstrip("\n")
    parts = line.split("|")
    
    # Must be exactly 4 fields based on Smarter Technologies spec
    if len(parts) < 4:
        return None
        
    src = parts[0].strip()
    dst = parts[1].strip()
    claim_id = parts[2].strip()
    status_code = parts[3].strip()
    
    return claim_id, status_code, src, dst, line


def sort_key_from_line(raw_line):
    parsed = parse_line(raw_line)
    if parsed is None:
        return "", "", "", ""
    claim_id, status_code, src, dst, _ = parsed
    return claim_id, status_code, src, dst


def stream_url_to_tempfile(url):
    tmp = tempfile.NamedTemporaryFile(mode="wb", delete=False, suffix=".txt")
    try:
        with urllib.request.urlopen(url) as response:
            while True:
                chunk = response.read(1024 * 1024)
                if not chunk:
                    break
                tmp.write(chunk)
    finally:
        tmp.close()
    return tmp.name


def write_sorted_chunk(lines_buffer):
    lines_buffer.sort(key=sort_key_from_line)
    chunk_file = tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", newline="\n", delete=False, suffix=".chunk"
    )
    try:
        for line in lines_buffer:
            chunk_file.write(line)
            if not line.endswith("\n"):
                chunk_file.write("\n")
    finally:
        chunk_file.close()
    return chunk_file.name


def external_sort_to_chunks(input_path):
    chunk_paths = []
    lines_buffer = []
    with open(input_path, "r", encoding="utf-8", errors="strict", newline="") as infile:
        for line in infile:
            lines_buffer.append(line)
            if len(lines_buffer) >= CHUNK_SIZE:
                chunk_paths.append(write_sorted_chunk(lines_buffer))
                lines_buffer.clear()
    if lines_buffer:
        chunk_paths.append(write_sorted_chunk(lines_buffer))
    return chunk_paths


def merged_sorted_stream(chunk_paths):
    files = []
    try:
        iterables = []
        for path in chunk_paths:
            f = open(path, "r", encoding="utf-8", errors="strict", newline="")
            files.append(f)
            iterables.append(f)
        for line in heapq.merge(*iterables, key=sort_key_from_line):
            yield line
    finally:
        for f in files:
            try:
                f.close()
            except OSError:
                pass


def dfs_cycle(graph, node, visited, stack_set, path):
    visited.add(node)
    stack_set.add(node)
    path.append(node)

    longest_len = 0
    for neighbor in graph.get(node, []):
        if neighbor in stack_set:
            cycle_len = len(path) - path.index(neighbor)
            if cycle_len > longest_len:
                longest_len = cycle_len
        elif neighbor not in visited:
            child_len = dfs_cycle(graph, neighbor, visited, stack_set, path)
            if child_len > longest_len:
                longest_len = child_len

    path.pop()
    stack_set.remove(node)
    return longest_len


def longest_cycle_length(graph):
    longest_len = 0
    for start in graph.keys():
        visited = set()
        stack_set = set()
        cycle_len = dfs_cycle(graph, start, visited, stack_set, [])
        if cycle_len > longest_len:
            longest_len = cycle_len
    return longest_len


def log_terminal_hops(graph):
    indegree = defaultdict(int)
    out_nodes = set()
    all_nodes = set()

    for src, targets in graph.items():
        all_nodes.add(src)
        if targets:
            out_nodes.add(src)
        for dst in targets:
            all_nodes.add(dst)
            indegree[dst] += 1

    terminal_hops = [node for node in all_nodes if indegree[node] > 0 and node not in out_nodes]
    if not terminal_hops:
        return

    with open(ANOMALY_LOG_FILE, "a", encoding="utf-8", newline="\n") as log_file:
        for node in terminal_hops:
            log_file.write(f"Terminal Hops: {node}\n")


def process_group(graph, claim_id, status_code, max_result):
    if not graph:
        return max_result

    log_terminal_hops(graph)
    cycle_len = longest_cycle_length(graph)
    max_claim, max_status, max_cycle = max_result
    if cycle_len > max_cycle:
        return claim_id, status_code, cycle_len
    return max_result


def cleanup_paths(paths):
    for p in paths:
        if p and os.path.exists(p):
            try:
                os.remove(p)
            except OSError:
                pass


def run(input_arg):
    downloaded_file = None
    if input_arg.startswith("http"):
        downloaded_file = stream_url_to_tempfile(input_arg)
        input_path = downloaded_file
    else:
        input_path = input_arg

    chunk_paths = []
    try:
        chunk_paths = external_sort_to_chunks(input_path)
        if not chunk_paths:
            print(",,0")
            return

        current_claim = None
        current_status = None
        graph = defaultdict(list)
        max_result = ("", "", 0)

        for line in merged_sorted_stream(chunk_paths):
            parsed = parse_line(line)
            if parsed is None:
                continue
            claim_id, status_code, src, dst, _ = parsed

            if current_claim is None:
                current_claim = claim_id
                current_status = status_code

            if claim_id != current_claim or status_code != current_status:
                max_result = process_group(graph, current_claim, current_status, max_result)
                graph.clear()
                current_claim = claim_id
                current_status = status_code

            graph[src].append(dst)
            if dst not in graph:
                graph[dst] = []

        if current_claim is not None:
            max_result = process_group(graph, current_claim, current_status, max_result)

        print(f"{max_result[0]},{max_result[1]},{max_result[2]}")
    finally:
        cleanup_paths(chunk_paths)
        cleanup_paths([downloaded_file] if downloaded_file else [])


def main():
    if len(sys.argv) < 2:
        print("Usage: python3 scripts/my_solution.py <dataset_path_or_url>", file=sys.stderr)
        raise SystemExit(1)
    run(sys.argv[1])


if __name__ == "__main__":
    main()
