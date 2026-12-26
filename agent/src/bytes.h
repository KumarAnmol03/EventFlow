#pragma once

#include <cstddef>
#include <cstdint>

namespace eventflow {

// Little-endian integers, written and read byte by byte. Never memcpy a struct to disk: the layout would then depend
// on the compiler's padding and the CPU's byte order.

template <typename T>
void store_le(char* p, T v) {
  for (size_t i = 0; i < sizeof(T); ++i) p[i] = static_cast<char>((v >> (8 * i)) & 0xFFu);
}

template <typename T>
T load_le(const char* p) {
  T v = 0;
  for (size_t i = 0; i < sizeof(T); ++i) v = static_cast<T>(v | T{static_cast<unsigned char>(p[i])} << (8 * i));
  return v;
}

}  // namespace eventflow
