//hello
//This is the file for the SHA256 hashing algorithm implementation in C++. It provides functions to compute the SHA256 hash of input data. The implementation follows the standard SHA256 algorithm as defined by the National Institute of Standards and Technology (NIST).
// The code includes necessary headers, defines the SHA256 class, and implements the core functions for initializing, updating, and finalizing the hash computation. It also includes utility functions for converting data to and from hexadecimal representation.
#ifndef SHA256_HPP
#define SHA256_HPP

#include <cstdint>
#include <vector>
#include <string>

class SHA256 {
public:
    SHA256();
    void update(const std::vector<uint8_t>& data);
    std::vector<uint8_t> final();
    static std::string to_hex(const std::vector<uint8_t>& hash);
    static std::vector<uint8_t> from_hex(const std::string& hex);

private:
    void transform(const uint8_t block[64]);
    std::vector<uint8_t> buffer;
    uint64_t total_length;
    std::vector<uint32_t> state;
};

#endif // SHA256_HPP
