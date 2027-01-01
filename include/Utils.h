/*
 * This file is part of ePipe
 * Copyright (C) 2019, Logical Clocks AB. All rights reserved
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public License
 * as published by the Free Software Foundation; either version 2
 * of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program; if not, write to the Free Software
 * Foundation, Inc., 59 Temple Place - Suite 330, Boston, MA  02111-1307, USA.
 */

#ifndef UTILS_H
#define UTILS_H

#include "common.h"
#include "Logger.h"
#include<cstdlib>
#include<cstring>

typedef boost::posix_time::ptime ptime;

typedef Ndb* SConn;

struct MConn {
  SConn hopsConnection;
  SConn hopsworksConnection;
};

namespace Utils {

  // The text with every byte that is not part of valid UTF-8 replaced by U+FFFD. OpenSearch refuses JSON that is not
  // UTF-8, and HopsFS keeps whatever bytes a user stores in an xattr.
  inline static std::string validUtf8(const std::string& text) {
    std::string out;
    const size_t size = text.size();
    size_t copied = 0;
    size_t i = 0;
    while (i < size) {
      const unsigned char first = text[i];
      size_t length = first < 0x80 ? 1 : first >= 0xC2 && first <= 0xDF ? 2 : (first & 0xF0) == 0xE0 ? 3
          : first >= 0xF0 && first <= 0xF4 ? 4 : 0;
      bool valid = length > 0 && i + length <= size;
      for (size_t j = 1; valid && j < length; j++) {
        valid = (static_cast<unsigned char>(text[i + j]) & 0xC0) == 0x80;
      }
      if (valid && length > 2) {
        const unsigned char second = text[i + 1];
        // Overlong forms, surrogates and code points past U+10FFFF.
        valid = !(first == 0xE0 && second < 0xA0) && !(first == 0xED && second > 0x9F)
            && !(first == 0xF0 && second < 0x90) && !(first == 0xF4 && second > 0x8F);
      }
      if (valid) {
        i += length;
        continue;
      }
      out.append(text, copied, i - copied).append("\xEF\xBF\xBD");
      copied = ++i;
    }
    return copied == 0 ? text : out.append(text, copied, std::string::npos);
  }
  
  inline static ptime getCurrentTime() {
    //return boost::posix_time::microsec_clock::universal_time()
    return boost::posix_time::microsec_clock::local_time();
  }

  inline static double getTimeDiffInMilliseconds(ptime start, ptime end) {
    boost::posix_time::time_duration diff = end - start;
    return diff.total_microseconds() / 1000.0;
  }

  inline static double getTimeDiffInSeconds(ptime start, ptime end) {
   return getTimeDiffInMilliseconds(start, end) / 1000.0;
  }

  inline static std::string concat(const char* a, const std::string b) {
    std::string buf(a);
    buf.append(b);
    return buf;
  }
  
  inline static std::string to_string(UISet& set) {
    std::stringstream out;
    out << "[";
    unsigned int i = 0;
    for (UISet::iterator it = set.begin(); it != set.end(); ++it, i++) {
      out << *it << (i < set.size() ? "," : "");
    }
    out << "]";
    return out.str();
  }
}

#endif /* UTILS_H */

