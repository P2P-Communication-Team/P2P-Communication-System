#pragma once

#include "../storage/file_catalog.hpp"
#include <iostream>

namespace p2p::cli {

inline void handle_list_files(const storage::FileCatalog& catalog, std::ostream& out = std::cout) {
    // TODO:
    // 1. Call catalog.get_all_files()
    // 2. For each file, print: Filename | Size (MB) | FileID (short hex) | TotalChunks | Holder PeerIDs
}

} // namespace p2p::cli