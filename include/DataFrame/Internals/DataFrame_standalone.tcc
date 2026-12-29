// Hossein Moein
// December 30, 2019
/*
Copyright (c) 2019-2030, Hossein Moein
All rights reserved.

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are met:
* Redistributions of source code must retain the above copyright
  notice, this list of conditions and the following disclaimer.
* Redistributions in binary form must reproduce the above copyright
  notice, this list of conditions and the following disclaimer in the
  documentation and/or other materials provided with the distribution.
* Neither the name of Hossein Moein and/or the DataFrame nor the
  names of its contributors may be used to endorse or promote products
  derived from this software without specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
DISCLAIMED. IN NO EVENT SHALL Hossein Moein BE LIABLE FOR ANY
DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
(INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND
ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
(INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
*/

#pragma once

#include <DataFrame/Utils/Concepts.h>
#include <DataFrame/Utils/DateTime.h>
#include <DataFrame/Utils/Endianness.h>
#include <DataFrame/Utils/FixedSizeString.h>
#include <DataFrame/Utils/Matrix.h>
#include <DataFrame/Utils/Threads/ThreadGranularity.h>

#include <algorithm>
#include <bit>
#include <cctype>
#include <charconv>
#include <cstdlib>
#include <cstring>
#include <future>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <numeric>
#include <ranges>
#include <set>
#include <sstream>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <utility>

// ----------------------------------------------------------------------------

namespace hmdf
{

using _TypeInfoRef_ = std::reference_wrapper<const std::type_info>;

struct  _TypeinfoHasher_  {

    std::size_t
    operator()(const _TypeInfoRef_ item) const  {

        return (item.get().hash_code());
    }
};

// -------------------------------------

struct  _TypeinfoEqualTo_  {

    bool
    operator()(const _TypeInfoRef_ lhs, const _TypeInfoRef_ rhs) const {

        return (lhs.get() == rhs.get());
    }
};

// -------------------------------------

// This is used for writing to files
//
static const
std::unordered_map<_TypeInfoRef_,
                   const char *const,
                   _TypeinfoHasher_,
                   _TypeinfoEqualTo_>   _typeinfo_name_  {

    // Numerics
    //
    { typeid(float), "float" },
    { typeid(double), "double" },
    { typeid(long double), "longdouble" },
    { typeid(short int), "short" },
    { typeid(unsigned short int), "ushort" },
    { typeid(int), "int" },
    { typeid(unsigned int), "uint" },
    { typeid(long int), "long" },
    { typeid(unsigned long int), "ulong" },
    { typeid(long long int), "longlong" },
    { typeid(unsigned long long int), "ulonglong" },
    { typeid(char), "char" },
    { typeid(unsigned char), "uchar" },
    { typeid(bool), "bool" },

    // Strings
    //
    { typeid(std::string), "string" },
    { typeid(const char *), "string" },
    { typeid(char *), "string" },
    { typeid(String8), "vstr8" },
    { typeid(String16), "vstr16" },
    { typeid(String32), "vstr32" },
    { typeid(String64), "vstr64" },
    { typeid(String128), "vstr128" },
    { typeid(String512), "vstr512" },
    { typeid(String1K), "vstr1K" },
    { typeid(String2K), "vstr2K" },

    // DateTime
    //
    { typeid(DateTime), "DateTime" },

    // Pairs
    //
    { typeid(std::pair<std::string, double>), "str_dbl_pair" },
    { typeid(std::pair<std::string, std::string>), "str_str_pair" },
    { typeid(std::pair<double, double>), "dbl_dbl_pair" },

    // Containers
    //
    { typeid(std::vector<double>), "dbl_vec" },
    { typeid(std::vector<std::string>), "str_vec" },
    { typeid(std::set<double>), "dbl_set" },
    { typeid(std::set<std::string>), "str_set" },
    { typeid(std::map<std::string, double>), "str_dbl_map" },
    { typeid(std::unordered_map<std::string, double>), "str_dbl_unomap" },
};

// -------------------------------------

// This is used for reading from files
//
static const
std::unordered_map<std::string, file_dtypes>    _typename_id_  {

    // Numerics
    //
    { "float", file_dtypes::FLOAT },
    { "double", file_dtypes::DOUBLE },
    { "longdouble", file_dtypes::LONG_DOUBLE },
    { "short", file_dtypes::SHORT },
    { "ushort", file_dtypes::USHORT },
    { "int", file_dtypes::INT },
    { "uint", file_dtypes::UINT },
    { "long", file_dtypes::LONG },
    { "ulong", file_dtypes::ULONG },
    { "longlong", file_dtypes::LONG_LONG },
    { "ulonglong", file_dtypes::ULONG_LONG },
    { "char", file_dtypes::CHAR },
    { "uchar", file_dtypes::UCHAR },
    { "bool", file_dtypes::BOOL },

    // Strings
    //
    { "string", file_dtypes::STRING },
    { "vstr8", file_dtypes::VSTR8 },
    { "vstr16", file_dtypes::VSTR16 },
    { "vstr32", file_dtypes::VSTR32 },
    { "vstr64", file_dtypes::VSTR64 },
    { "vstr128", file_dtypes::VSTR128 },
    { "vstr512", file_dtypes::VSTR512 },
    { "vstr1K", file_dtypes::VSTR1K },
    { "vstr2K", file_dtypes::VSTR2K },

    // DateTime
    //
    { "DateTime", file_dtypes::DATETIME },
    { "DateTimeAME", file_dtypes::DATETIME_AME },
    { "DateTimeEUR", file_dtypes::DATETIME_EUR },
    { "DateTimeISO", file_dtypes::DATETIME_ISO },

    // Pairs
    //
    { "str_dbl_pair", file_dtypes::STR_DBL_PAIR },
    { "str_str_pair", file_dtypes::STR_STR_PAIR },
    { "dbl_dbl_pair", file_dtypes::DBL_DBL_PAIR },

    // Containers
    //
    { "dbl_vec", file_dtypes::DBL_VEC },
    { "str_vec", file_dtypes::STR_VEC },
    { "dbl_set", file_dtypes::DBL_SET },
    { "str_set", file_dtypes::STR_SET },
    { "str_dbl_map", file_dtypes::STR_DBL_MAP },
    { "str_dbl_unomap", file_dtypes::STR_DBL_UNOMAP },
};

// -------------------------------------

// This is used for translating DateTime formats to strings for writing files
//
static const
std::unordered_map<DT_FORMAT, const char *const>    _dtformat_str_  {

    { DT_FORMAT::DT_PRECISE, "DateTime" },
    { DT_FORMAT::ISO_DT_TM, "DateTimeISO" },
    { DT_FORMAT::AMR_DT_TM, "DateTimeAME" },
    { DT_FORMAT::EUR_DT_TM, "DateTimeEUR" },
    { DT_FORMAT::ISO_DT, "DateTimeISO" },
    { DT_FORMAT::AMR_DT, "DateTimeAME" },
    { DT_FORMAT::EUR_DT, "DateTimeEUR" },
};

// ----------------------------------------------------------------------------

template<typename S, typename F, typename L>
static S &operator << (S &stream, const std::pair<F, L> &data);

template<typename S, typename T, typename A>
static S &operator << (S &stream, const std::vector<T, A> &data);

template<typename S, typename T>
static S &operator << (S &stream, const std::set<T> &data);

template<typename S, typename T, std::size_t N>
static S &operator << (S &stream, const std::array<T, N> &data);

template<typename S, typename K, typename V>
static S &operator << (S &stream, const std::map<K, V> &data);

template<typename S, typename K, typename V>
static S &operator << (S &stream, const std::unordered_map<K, V> &data);

template<typename S, typename T, matrix_orient MO>
static S &operator << (S &stream, const Matrix<T, MO> &data);

// ----------------------------------------------------------------------------

// Formatting a number with the stream's operator<< goes through the stream's
// locale machinery (num_put) and is slow. When the stream is in its default
// state, that formatting is exactly what std::to_chars produces (with
// chars_format::general and the stream's precision for floating points).
// So a plain stream is detected once per write, and then numbers are
// formatted with std::to_chars into a stack buffer.
// Streams that were customized (flags like fixed/scientific/showpos/hex,
// a width, or a non-classic locale) never take this path.
//
template<typename S>
inline static bool _is_plain_fmt_stream_(const S &o)  {

    return (o.flags() == (std::ios_base::skipws | std::ios_base::dec) &&
            o.width() == 0 &&
            o.precision() >= 0 &&
            o.getloc() == std::locale::classic());
}

// ----------------------------------------------------------------------------

template<std::integral T>
static inline T _atoi_(const char *str, int len)  {

    while (*str == ' ')  { ++str; --len; }

    int64_t sign { 1ll };

    if (*str == '-')  {  // Handle negative
        sign = -1ll;
        str += 1;
        len -= 1;
    }
    while (len > 0 &&  (! ::isdigit(str[len - 1])))  --len;

    int64_t value { 0 };

    switch(len)  {
        case 19: value += (str[len - 19] - '0') * 1'000'000'000'000'000'000ll;
        case 18: value += (str[len - 18] - '0') * 100'000'000'000'000'000ll;
        case 17: value += (str[len - 17] - '0') * 10'000'000'000'000'000ll;
        case 16: value += (str[len - 16] - '0') * 1'000'000'000'000'000ll;
        case 15: value += (str[len - 15] - '0') * 100'000'000'000'000ll;
        case 14: value += (str[len - 14] - '0') * 10'000'000'000'000ll;
        case 13: value += (str[len - 13] - '0') * 1'000'000'000'000ll;
        case 12: value += (str[len - 12] - '0') * 100'000'000'000ll;
        case 11: value += (str[len - 11] - '0') * 10'000'000'000ll;
        case 10: value += (str[len - 10] - '0') * 1'000'000'000ll;
        case  9: value += (str[len -  9] - '0') * 100'000'000ll;
        case  8: value += (str[len -  8] - '0') * 10'000'000ll;
        case  7: value += (str[len -  7] - '0') * 1'000'000ll;
        case  6: value += (str[len -  6] - '0') * 100'000ll;
        case  5: value += (str[len -  5] - '0') * 10'000ll;
        case  4: value += (str[len -  4] - '0') * 1'000ll;
        case  3: value += (str[len -  3] - '0') * 100ll;
        case  2: value += (str[len -  2] - '0') * 10ll;
        case  1: value += (str[len -  1] - '0');
    }

    return (static_cast<T>(value * sign));
}

// ----------------------------------------------------------------------------

// Converts a floating point token to T. This is the same as strtof(),
// strtod() or strtold(), but much faster (about 4x for a typical double),
// because glibc's strtod() is slow.
//
// std::from_chars() is locale independent and correctly rounded, so for every
// token it consumes completely, the result is identical to strtod()'s.
// Anything it does not consume completely (leading spaces or '+', hex floats,
// "nan(...)", trailing characters, ...) -- and any standard library that does
// not have floating point from_chars() -- goes to the strtod() family, so the
// behavior for those stays exactly as it was.
//
template<std::floating_point T>
static inline T _str_to_fp_(const std::string &value) noexcept  {

#ifdef __cpp_lib_to_chars
    const char  *first { value.data() };
    const char  *last { first + value.size() };
    T           result;
    const auto  [ptr, ec] { std::from_chars(first, last, result) };

    if (ec == std::errc{ } && ptr == last)  return (result);
#endif // __cpp_lib_to_chars

    if constexpr (std::is_same_v<T, float>)
        return (std::strtof(value.c_str(), nullptr));
    else if constexpr (std::is_same_v<T, double>)
        return (std::strtod(value.c_str(), nullptr));
    else
        return (std::strtold(value.c_str(), nullptr));
}

// ----------------------------------------------------------------------------

template<typename S, typename F, typename L>
static S &operator << (S &stream, const std::pair<F, L> &data)  {

    stream << '<' << data.first << ':' << data.second << '>';
    return (stream);
}

// ----------------------------------------------------------------------------

template<typename S, typename T, typename A>
static S &operator << (S &stream, const std::vector<T, A> &data)  {

    if (! data.empty())  {
        stream << data.size() << '[' << data[0];
        for (std::size_t i { 1 }; i < data.size(); ++i)
            stream << '|' << data[i];
        stream << ']';
    }
    return (stream);
}

// ----------------------------------------------------------------------------

template<typename S, typename T>
static S &operator << (S &stream, const std::set<T> &data)  {

    if (! data.empty())  {
        stream << data.size() << '[' << *(data.cbegin());
        for (auto citer { ++(data.cbegin()) }; citer != data.cend(); ++citer)
            stream << '|' << *citer;
        stream << ']';
    }
    return (stream);
}

// ----------------------------------------------------------------------------

template<typename S, typename T, std::size_t N>
static S &operator << (S &stream, const std::array<T, N> &data)  {

    if (! data.empty())  {
        stream << data.size() << '[' << data[0];
        for (std::size_t i { 1 }; i < data.size(); ++i)
            stream << '|' << data[i];
        stream << ']';
    }
    return (stream);
}

// ----------------------------------------------------------------------------

template<typename S, typename K, typename V>
static S &operator << (S &stream, const std::map<K, V> &data)  {

    if (! data.empty())  {
        stream << data.size() << '{'
               << data.cbegin()->first << ':' << data.cbegin()->second;
        for (auto citer { ++(data.cbegin()) }; citer != data.cend(); ++citer)
            stream << '|' << citer->first << ':' << citer->second;
        stream << '}';
    }
    return (stream);
}

// ----------------------------------------------------------------------------

template<typename S, typename K, typename V>
static S &operator << (S &stream, const std::unordered_map<K, V> &data)  {

    if (! data.empty())  {
        stream << data.size() << '{'
               << data.cbegin()->first << ':' << data.cbegin()->second;
        for (auto citer { ++(data.cbegin()) }; citer != data.cend(); ++citer)
            stream << '|' << citer->first << ':' << citer->second;
        stream << '}';
    }
    return (stream);
}

// ----------------------------------------------------------------------------

template<typename S, typename T, matrix_orient MO>
static S &operator << (S &stream, const Matrix<T, MO> &data)  {

    if (! data.empty())  {
        stream << data.rows() << 'X' << data.cols() << '[';
        for (long r { 0 }; r < data.rows(); ++r)  {
            for (long c { 0 }; c < data.cols(); ++c)
                stream << data(r, c) << '|';

            if (r < (data.rows() - 1))  stream << '\n';
            else  stream << ']';
        }
    }
    return (stream);
}

// ----------------------------------------------------------------------------

template<typename T>
struct  FloatHash  {

    explicit FloatHash(T e = T(1e-7)) : epsilon_(e)  {  }

    std::size_t operator()(T val) const noexcept  {

        if (std::isnan(val))  return (0);  // all NaNs hash equal

        const std::hash<T>  hasher { };

        if (std::isinf(val))  return (hasher(val));

        // Snap to epsilon grid: values within epsilon of each other
        // round to the same grid point
        //
        const T snapped { std::round(val / epsilon_) * epsilon_ };

        return (hasher(snapped));
    }

private:

    const T epsilon_;
};

// ----------------------------------------------------------------------------

template<typename T>
struct  VectorHasher  {

    static constexpr bool   is_float { std::is_floating_point_v<T> };

    using hasher_t =
        typename std::conditional_t<is_float, FloatHash<T>, std::hash<T>>;

    template<typename A>
    std::size_t operator()(const std::vector<T, A> &vec) const  {

        return (static_hasher_(vec));
    }

    template<std::size_t N>
    std::size_t operator()(const std::array<T, N> &ary) const  {

        return (static_hasher_(ary));
    }

private:

    template<typename U>
    inline static std::size_t static_hasher_(const U &vec)  {

        std::size_t     seed { vec.size() };
        const hasher_t  hasher { };

        for (const auto x : vec)
            seed ^= hasher(x) + 0x9e3779b9 + (seed << 6) + (seed >> 2);

        return (seed);
    }
};

// ----------------------------------------------------------------------------

template<typename P>
struct  PairHasher  {

    static constexpr bool   f_is_float {
        std::is_floating_point_v<typename P::first_type>
    };
    static constexpr bool   s_is_float {
        std::is_floating_point_v<typename P::second_type>
    };

    static constexpr bool   f_is_vector {
        is_std_vector_v<typename P::first_type> ||
        is_std_array_v<typename P::first_type>
    };
    static constexpr bool   s_is_vector {
        is_std_vector_v<typename P::second_type> ||
        is_std_array_v<typename P::second_type>
    };

    using f_hasher_flt_t =
        typename std::conditional_t<f_is_float,
                                    FloatHash<typename P::first_type>,
                                    std::hash<typename P::first_type>>;
    using s_hasher_flt_t =
        typename std::conditional_t<s_is_float,
                                    FloatHash<typename P::second_type>,
                                    std::hash<typename P::second_type>>;

    using f_data_t =
        typename std::conditional_t<
            ! f_is_vector,
            lazy_type<typename P::first_type>,
            value_type_of<typename P::first_type>>::type;
    using s_data_t =
        typename std::conditional_t<
            ! s_is_vector,
            lazy_type<typename P::second_type>,
            value_type_of<typename P::second_type>>::type;

    using f_hasher_t = typename std::conditional_t<f_is_vector,
                                                   VectorHasher<f_data_t>,
                                                   f_hasher_flt_t>;
    using s_hasher_t = typename std::conditional_t<s_is_vector,
                                                   VectorHasher<s_data_t>,
                                                   s_hasher_flt_t>;

    inline std::size_t operator()(const P &lhs) const  {

        return (f_hasher_t{}(lhs.first) ^ (s_hasher_t{}(lhs.second) << 1));
    }
};

// ----------------------------------------------------------------------------

template<typename T>
struct  FloatEqual  {

    explicit FloatEqual(T e = T(1e-7)) : epsilon_(e)  {  }

    inline bool
    operator()(T a, T b) const noexcept { return(std::abs(a - b) < epsilon_); }

    template<typename A1, typename A2>
    bool operator()(const std::vector<T, A1> &vec1,
                    const std::vector<T, A2> &vec2) const  {

        if (vec1.size() != vec2.size())  return (false);
        for (std::size_t i { 0 }; const auto x : vec1)
            if (! (*this)(x, vec2[i++]))  return(false);
        return (true);
    }

    template<std::size_t N>
    bool operator()(const std::array<T, N> &ary1,
                    const std::array<T, N> &ary2) const  {

        for (std::size_t i { 0 }; const auto x : ary1)
            if (! (*this)(x, ary2[i++]))  return(false);
        return (true);
    }

private:

    const T epsilon_;
};

// ----------------------------------------------------------------------------

template<typename P>
struct  PairEqual  {

    static constexpr bool   f_is_vector {
        is_std_vector_v<typename P::first_type> ||
        is_std_array_v<typename P::first_type>
    };
    static constexpr bool   s_is_vector {
        is_std_vector_v<typename P::second_type> ||
        is_std_array_v<typename P::second_type>
    };

    using f_data_t =
        typename std::conditional_t<
            ! f_is_vector,
            lazy_type<typename P::first_type>,
            value_type_of<typename P::first_type>>::type;
    using s_data_t =
        typename std::conditional_t<
            ! s_is_vector,
            lazy_type<typename P::second_type>,
            value_type_of<typename P::second_type>>::type;

    static constexpr bool   f_is_float { std::is_floating_point_v<f_data_t> };
    static constexpr bool   s_is_float { std::is_floating_point_v<s_data_t> };

    using f_equal_t =
        std::conditional_t<f_is_vector, FloatEqual<f_data_t>,
                           std::conditional_t<
                               f_is_float,
                               FloatEqual<typename P::first_type>,
                               std::equal_to<typename P::first_type>>>;
    using s_equal_t =
        std::conditional_t<s_is_vector, FloatEqual<s_data_t>,
                           std::conditional_t<
                               s_is_float,
                               FloatEqual<typename P::second_type>,
                               std::equal_to<typename P::second_type>>>;

    inline bool operator()(const P &lhs, const P &rhs) const  {

        return (f_equal_t{}(lhs.first, rhs.first) &&
                s_equal_t{}(lhs.second, rhs.second));
    }
};

// ----------------------------------------------------------------------------

template<typename DF, typename T>
static inline auto &
_create_column_from_triple_(DF &df, T &triple) {

    using ValueType = typename std::tuple_element<2, T>::type::result_type;

    return (df.template create_column<ValueType>(std::get<1>(triple), false));
}

// ----------------------------------------------------------------------------

// Lexicographic "less" over all the group-by columns. Ties are broken by the
// original row number, so the order is total and rows of the same group keep
// their original relative order (i.e. the sort is stable, but it is a plain
// sort of indices and doesn't need the extra buffer stable_sort allocates).
// Visitors that are sensitive to the order of rows within a group (First,
// Last, running averages, ...) rely on this.
//
template<std::size_t I = 0, typename KEYS>
static inline bool
_groupby_less_(const KEYS &keys, std::size_t lhs, std::size_t rhs)  {

    if constexpr (I == std::tuple_size_v<KEYS>)  {
        return (lhs < rhs);
    }
    else  {
        const auto  &col { *(std::get<I>(keys)) };

        if (col[lhs] != col[rhs])  return (col[lhs] < col[rhs]);
        return (_groupby_less_<I + 1>(keys, lhs, rhs));
    }
}

// ----------------------------------------------------------------------------

template<typename KEYS>
static inline bool
_groupby_equal_(const KEYS &keys, std::size_t lhs, std::size_t rhs)  {

    return (std::apply([lhs, rhs](const auto *... col) -> bool  {
                           return (((*col)[lhs] == (*col)[rhs]) && ...);
                       },
                       keys));
}

// ----------------------------------------------------------------------------

// The one implementation behind groupby1(), groupby2() and groupby3().
// It sorts (only if necessary) the row numbers by the group-by columns, finds
// the group boundaries once, and then feeds every group to every
// (column, result name, visitor) triple.
//
// keys is a tuple of pointers to the group-by columns. names are their names
// (or DF_INDEX_COL_NAME).
//
template<typename SRC_DF, typename DST_DF, typename I_V,
         typename ... Vs, typename ... Ts>
static inline void
_groupby_impl_(const SRC_DF &source,
               DST_DF &dest,
               I_V &idx_visitor,
               const std::tuple<const Vs * ...> &keys,
               const std::array<const char *, sizeof ... (Vs)> &names,
               std::tuple<Ts ...> &triples)  {

    using size_type = std::size_t;
    using sort_vec_t = typename SRC_DF::template StlVecType<size_type>;

    constexpr size_type KEY_COUNT { sizeof ... (Vs) };

    const auto  &src_idx { source.get_index() };
    size_type   n { size_type(src_idx.size()) };

    std::apply([&n](const auto *... col) -> void  {
                   ((n = std::min(n, size_type(col->size()))), ...);
               },
               keys);

    // sort_v stays empty, if the rows are already sorted
    //
    sort_vec_t  sort_v;
    bool        sorted { true };

    for (size_type i { 1 }; i < n; ++i)  {
        if (_groupby_less_(keys, i, i - 1))  {
            sorted = false;
            break;
        }
    }
    if (! sorted)  {
        sort_v.resize(n);
        if constexpr ((std::is_trivially_copyable_v<typename Vs::value_type> &&
                       ...) &&
                      (sizeof(typename Vs::value_type) + ... +
                       sizeof(size_type)) <= 32)  {
            // Small keys: sort (keys ..., row number) tuples. Comparing
            // values stored contiguously is much more cache friendly than
            // going through the row numbers into the columns. The row number
            // is the last tuple element, so it also breaks the ties.
            //
            using packed_t =
                std::tuple<typename Vs::value_type ..., size_type>;

            std::vector<packed_t>   packed;

            packed.resize(n);
            for (size_type i { 0 }; i < n; ++i)  {
                packed[i] =
                    std::apply([i](const auto *... col) -> packed_t  {
                                   return (packed_t((*col)[i] ..., i));
                               },
                               keys);
            }
            std::ranges::sort(packed);
            for (size_type i { 0 }; i < n; ++i)
                sort_v[i] = std::get<KEY_COUNT>(packed[i]);
        }
        else  {
            std::iota(sort_v.begin(), sort_v.end(), 0);
            std::ranges::sort(sort_v,
                              [&keys](size_type lhs, size_type rhs) -> bool  {
                                  return (_groupby_less_(keys, lhs, rhs));
                              });
        }
    }

    const auto  pos =
        [&sort_v = std::as_const(sort_v), sorted](size_type i) -> size_type  {
            return (sorted ? i : sort_v[i]);
        };

    // bounds[g] is where group g starts in the sorted order. The last element
    // is n.
    //
    sort_vec_t  bounds;

    if (n > 0)  {
        bounds.push_back(0);

        size_type   prev { pos(0) };

        for (size_type i { 1 }; i < n; ++i)  {
            const size_type cur { pos(i) };

            if (! _groupby_equal_(keys, cur, prev))
                bounds.push_back(i);
            prev = cur;
        }
        bounds.push_back(n);
    }

    const size_type group_count { bounds.empty() ? 0 : bounds.size() - 1 };

    if constexpr (sizeof ... (Ts) > 0)  {
        // The result index and the group-by columns are built only once
        //
        auto    &dst_idx { dest.get_index() };
        // Braced initialization guarantees the columns are created in the
        // order the group-by columns were specified.
        //
        auto    key_cols =
            [&]<size_type ... Is>(std::index_sequence<Is ...>)  {
                return (std::tuple {
                    (::strcmp(names[Is], DF_INDEX_COL_NAME)
                         ? &(dest.template create_column<
                                 typename Vs::value_type>(names[Is]))
                         : static_cast<std::add_pointer_t<decltype(
                               dest.template create_column<
                                   typename Vs::value_type>(names[Is]))>>(
                                   nullptr)) ...
            });
        }(std::make_index_sequence<KEY_COUNT>());

        dst_idx.reserve(group_count);
        std::apply([group_count](auto *... kc) -> void  {
                       ((kc ? kc->reserve(group_count) : void()), ...);
                   },
                   key_cols);
        for (size_type g { 0 }; g < group_count; ++g)  {
            idx_visitor.pre();
            for (size_type j { bounds[g] }; j < bounds[g + 1]; ++j)  {
                const size_type p { pos(j) };

                idx_visitor(src_idx[p], src_idx[p]);
            }
            idx_visitor.post();
            dst_idx.push_back(idx_visitor.get_result());

            const size_type last { pos(bounds[g + 1] - 1) };

            [&]<size_type ... Is>(std::index_sequence<Is ...>)  {
                ((std::get<Is>(key_cols)
                      ? std::get<Is>(key_cols)->push_back(
                            (*std::get<Is>(keys))[last])
                      : void()), ...);
            }(std::make_index_sequence<KEY_COUNT>());
        }
    }

    const auto  load_one =
        [&source, &dest, &src_idx, &bounds, &pos, group_count]
        (auto &triple) -> void  {
            using ValueType =
                typename std::tuple_element<
                    2, std::remove_reference_t<decltype(triple)>>::
                        type::value_type;

            const auto      &src_vec {
                source.template get_column<ValueType>(std::get<0>(triple),
                                                      false)
            };
            const size_type src_size { size_type(src_vec.size()) };
            auto            &dst_vec { _create_column_from_triple_(dest,
                                                                   triple) };
            auto            &visitor { std::get<2>(triple) };

            dst_vec.reserve(group_count);
            for (size_type g { 0 }; g < group_count; ++g) [[likely]]  {
                visitor.pre();
                for (size_type j { bounds[g] }; j < bounds[g + 1]; ++j)  {
                    const size_type p { pos(j) };

                    // A column shorter than the group-by columns has no value
                    // for its trailing rows
                    //
                    if (p < src_size) [[likely]]
                        visitor(src_idx[p], src_vec[p]);
                }
                visitor.post();
                dst_vec.push_back(visitor.get_result());
            }
        };

    std::apply([&load_one](auto &... triple) -> void  {
                   (load_one(triple), ...);
               },
               triples);
}

// ----------------------------------------------------------------------------

// Day number (days since 1970-01-01) of a YYYYMMDD date. Proleptic Gregorian.
//
static inline long long
_resample_day_number_(long long date)  {

    const long long m { (date / 100) % 100 };
    const long long d { date % 100 };
    const long long y { date / 10000 - (m <= 2 ? 1 : 0) };
    const long long era { (y >= 0 ? y : y - 399) / 400 };
    const long long yoe { y - era * 400 };
    const long long doy { (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1 };
    const long long doe { yoe * 365 + yoe / 4 - yoe / 100 + doy };

    return (era * 146097 + doe - 719468);
}

// ----------------------------------------------------------------------------

// Calendar week of a YYYYMMDD date. Weeks start on Sunday, 1970-01-01 (a
// Thursday) is in week 0.
//
static inline long long
_resample_week_number_(long long date)  {

    const long long w { _resample_day_number_(date) + 4 };

    return (w >= 0 ? w / 7 : -((-w + 6) / 7));
}

// ----------------------------------------------------------------------------

// Computes, once and from the index column only, where each resample bucket
// ends. The result is ascending. Bucket 0 is [0, ends[0]), bucket k is
// [ends[k - 1], ends[k]). Rows from ends.back() on belong to a bucket that is
// not complete, and are not reported.
// This is all the date arithmetic there is in resample(). Each column, no
// matter how many, only walks these ranges.
//
template<typename SI>
static inline std::vector<std::size_t>
_resample_bounds_(const SI &src_idx,
                  std::size_t src_s,
                  std::size_t interval_num,
                  time_frequency tf)  {

    const double                int_d { static_cast<double>(interval_num) };
    std::vector<std::size_t>    ends;

    // secondly, minutely, hourly, daily: A bucket ends when the elapsed time
    // since the bucket's first row reaches the interval.
    //
    const auto  scan_elapsed =
        [&ends, &src_idx, src_s, int_d](auto to_unit) -> void  {
            if (src_s == 0)  return;

            const auto  tz { src_idx[0].get_timezone() };
            const auto  to_time =
                [](const DateTime &dt) -> double  {
                    return (static_cast<double>(dt.time()) +
                            static_cast<double>(dt.nanosec()) / 1000000000.0);
                };
            double      marker_t { to_time(src_idx[0]) };

            for (std::size_t i { 0 }; i < src_s; ++i) [[likely]]  {
                const auto  &dt { src_idx[i] };

                if (dt.get_timezone() != tz) [[unlikely]]
                    throw NotImplemented(
                        "DateTime::diff_seconds(): "
                        "Time difference between different time zones "
                        "is not implemented currently.");

                const double    t { to_time(dt) };

                if (to_unit(t - marker_t) >= int_d)  {
                    ends.push_back(i);
                    marker_t = t;
                }
            }
        };

    // weekly, monthly, annual: A bucket ends after interval_num changes of
    // the calendar period (week, month, year). A change is relative to the
    // period of the first row of the current period, so it is a different
    // period, not a different weekday or month number.
    // The period is a function of the date only. Consecutive rows very often
    // have the same date (intraday data), so it is calculated only when the
    // date changes.
    //
    const auto  scan_periods =
        [&ends, &src_idx, src_s, interval_num](auto period_of) -> void  {
            if (src_s == 0)  return;

            std::size_t count { 0 };
            long long   cur_date { static_cast<long long>(src_idx[0].date()) };
            long long   p { period_of(cur_date) };
            long long   marker_p { p };

            for (std::size_t i { 0 }; i < src_s; ++i) [[likely]]  {
                const long long date {
                    static_cast<long long>(src_idx[i].date())
                };

                if (date != cur_date) [[unlikely]]  {
                    cur_date = date;
                    p = period_of(date);
                }
                if (p != marker_p)  {
                    count += 1;
                    marker_p = p;
                }
                if (count >= interval_num)  {
                    ends.push_back(i);
                    marker_p = p;
                    count = 0;
                }
            }
        };

    if (tf == time_frequency::secondly)
        scan_elapsed([](double secs) -> double  { return (secs); });
    else if (tf == time_frequency::minutely)
        scan_elapsed([](double secs) -> double  { return (secs / 60.0); });
    else if (tf == time_frequency::hourly)
        scan_elapsed(
            [](double secs) -> double  { return ((secs / 60.0) / 60.0); });
    else if (tf == time_frequency::daily)
        scan_elapsed(
            [](double secs) -> double  {
                return (((secs / 60.0) / 60.0) / 24.0);
            });
    else if (tf == time_frequency::weekly)
        scan_periods(
            [](long long date) -> long long  {
                return (_resample_week_number_(date));
            });
    else if (tf == time_frequency::monthly)
        scan_periods([](long long date) -> long long  { return (date / 100); });
    else if (tf == time_frequency::annual)
        scan_periods(
            [](long long date) -> long long  { return (date / 10000); });
    else
        throw NotImplemented("_resample_bounds_(): "
                             "Time frequency is not implemented");

    return (ends);
}

// ----------------------------------------------------------------------------

// Runs the visitor over each complete bucket in ends, that is entirely inside
// the first src_s rows, and appends the results to dst_vec.
//
template<typename DV, typename SI, typename SV, typename VIS>
static inline void
_resample_apply_(DV &dst_vec,
                 const SI &src_idx,
                 const SV &src_vec,
                 const std::vector<std::size_t> &ends,
                 VIS &visitor,
                 std::size_t src_s)  {

    // A bucket ends at ends[k], so it needs row ends[k] to exist
    //
    const std::size_t   bucket_count {
        static_cast<std::size_t>(
            std::lower_bound(ends.begin(), ends.end(), src_s) - ends.begin())
    };
    std::size_t         start { 0 };

    dst_vec.reserve(bucket_count);
    for (std::size_t b { 0 }; b < bucket_count; ++b)  {
        const std::size_t   end { ends[b] };

        visitor.pre();
        for (std::size_t i { start }; i < end; ++i) [[likely]]
            visitor(src_idx[i], src_vec[i]);
        visitor.post();
        dst_vec.push_back(visitor.get_result());
        start = end;
    }
}

// ----------------------------------------------------------------------------

template<typename DF, typename RES_DF, typename T>
static inline void
_load_resample_data_(const DF &source,
                     RES_DF &dest,
                     const std::vector<std::size_t> &ends,
                     T &triple,
                     std::vector<std::future<void>> &futures) {

    using ValueType = typename std::tuple_element<2, T>::type::value_type;

    const auto          &src_idx { source.get_index() };
    const auto          &src_vec {
        source.template get_column<ValueType>(std::get<0>(triple))
    };
    auto                &dst_vec { _create_column_from_triple_(dest, triple) };
    const std::size_t   src_s { std::min(src_vec.size(), src_idx.size()) };
    auto                &visitor { std::get<2>(triple) };
    const auto          thread_level {
        (src_idx.size() < ThreadPool::MUL_THR_THHOLD)
            ? 0L : ThreadGranularity::get_thread_level()
    };

    if (thread_level > 3)  {
        futures.emplace_back(
            ThreadGranularity::thr_pool_.dispatch(
                false,
                _resample_apply_<std::decay_t<decltype(dst_vec)>,
                                 std::decay_t<decltype(src_idx)>,
                                 std::decay_t<decltype(src_vec)>,
                                 std::decay_t<decltype(visitor)>>,
                    std::ref(dst_vec),
                    std::cref(src_idx),
                    std::cref(src_vec),
                    std::cref(ends),
                    std::ref(visitor),
                    src_s));
    }
    else  {
        _resample_apply_(dst_vec, src_idx, src_vec, ends, visitor, src_s);
    }
}

// ----------------------------------------------------------------------------

// by_count buckets all have exactly "step" elements, so bucket k is the half
// open range [k * step, (k + 1) * step). step is 0 for by_distance.
//
template<typename V>
static inline std::size_t
_bucketize_step_(const V &value, bucket_type bt)  {

    return (bt == bucket_type::by_count ? std::size_t(value) : std::size_t(0));
}

// ----------------------------------------------------------------------------

// by_distance only: Computes the bucket boundaries once, from the index column
// only. Bucket k is the half open range [bounds[k], bounds[k + 1]). Every
// column is then bucketized by just walking these ranges. So, no matter how
// many columns there are, the index is scanned (and compared against the
// distance) once.
//
template<typename SI, typename V>
static inline void
_bucketize_bounds_(std::vector<std::size_t> &bounds,
                   const SI &src_idx,
                   const V &value,
                   std::size_t idx_s,
                   bucket_type bt)  {

    using src_type = typename SI::value_type;

    bounds.push_back(0);
    if (bt == bucket_type::by_distance)  {
        // A DateTime cannot be constructed from a plain number of units.
        // The difference between two DateTimes is in seconds.
        //
        using dist_type =
            std::conditional_t<std::is_same_v<src_type, DateTime>,
                               double, src_type>;

        if constexpr (requires (const src_type &a, const src_type &b)  {
                          { a - b >= dist_type(value) } ->
                              std::convertible_to<bool>;
                      })  {
            const dist_type dist { dist_type(value) };
            std::size_t     marker { 0 };

            for (std::size_t i { 0 }; i < idx_s; ++i) [[likely]]
                if (src_idx[i] - src_idx[marker] >= dist)  {
                    bounds.push_back(i);
                    marker = i;
                }
        }
        else
            throw DataFrameError("bucketize(): by_distance requires an index "
                                 "type that supports subtraction and "
                                 "comparison");
    }
}

// ----------------------------------------------------------------------------

// Returns the number of buckets that are complete in the first src_s elements
// of a column.
// by_distance: A bucket is closed by the first element of the next bucket.
//              So, the end of the bucket must be an existing element (<).
// by_count:    A bucket of exactly "step" elements is complete as soon as
//              its last element exists (<=).
//
static inline std::size_t
_bucketize_count_(const std::vector<std::size_t> &bounds,
                  std::size_t src_s,
                  std::size_t step)  {

    if (step)  return (src_s / step);

    const auto  first { bounds.begin() + 1 };

    return (std::size_t(std::lower_bound(first, bounds.end(), src_s) - first));
}

// ----------------------------------------------------------------------------

template<typename DV, typename SI, typename SV, typename VIS>
static inline void
_bucketize_core_(DV &dst_vec,
                 const SI &src_idx,
                 const SV &src_vec,
                 const std::vector<std::size_t> &bounds,
                 std::size_t step,
                 std::size_t nbuckets,
                 VIS &visitor)  {

    dst_vec.reserve(nbuckets);
    for (std::size_t k { 0 }; k < nbuckets; ++k) [[likely]]  {
        const std::size_t   begin { step ? k * step : bounds[k] };
        const std::size_t   end { step ? begin + step : bounds[k + 1] };

        visitor.pre();
        for (std::size_t j { begin }; j < end; ++j)
            visitor(src_idx[j], src_vec[j]);
        visitor.post();
        dst_vec.push_back(visitor.get_result());
    }
}

// ----------------------------------------------------------------------------

template<typename DF, typename RES_DF, typename T>
static inline void
_load_bucket_data_(const DF &source,
                   RES_DF &dest,
                   const std::vector<std::size_t> &bounds,
                   std::size_t step,
                   T &triple,
                   std::vector<std::future<void>> &futures) {

    using ValueType = typename std::tuple_element<2, T>::type::value_type;

    const auto          &src_idx { source.get_index() };
    const auto          &src_vec {
        source.template get_column<ValueType>(std::get<0>(triple))
    };
    auto                &dst_vec { _create_column_from_triple_(dest, triple) };
    const std::size_t   src_s { std::min(src_vec.size(), src_idx.size()) };
    const std::size_t   nbuckets { _bucketize_count_(bounds, src_s, step) };
    auto                &visitor { std::get<2>(triple) };
    const auto          thread_level {
        (src_idx.size() < ThreadPool::MUL_THR_THHOLD)
            ? 0L : ThreadGranularity::get_thread_level()
    };

    if (thread_level > 3)  {
        futures.emplace_back(
            ThreadGranularity::thr_pool_.dispatch(
                false,
                _bucketize_core_<std::decay_t<decltype(dst_vec)>,
                                 std::decay_t<decltype(src_idx)>,
                                 std::decay_t<decltype(src_vec)>,
                                 std::decay_t<decltype(visitor)>>,
                    std::ref(dst_vec),
                    std::cref(src_idx),
                    std::cref(src_vec),
                    std::cref(bounds),
                    step,
                    nbuckets,
                    std::ref(visitor)));
    }
    else  {
        _bucketize_core_(dst_vec, src_idx, src_vec, bounds, step, nbuckets,
                         visitor);
    }
}

// ----------------------------------------------------------------------------

template<typename S, typename T>
inline static S &_write_json_df_index_(S &o, const T &value)  {

    return (o << value);
}

// ----------------------------------------------------------------------------

template<typename S>
inline static S &_write_json_df_index_(S &o, const DateTime &value)  {

    return (o << value.time() << '.' << value.nanosec());
}

// ----------------------------------------------------------------------------

template<typename S>
inline static S &_write_json_df_index_(S &o, const std::string &value)  {

    return (o << '"' << value << '"');
}

// ----------------------------------------------------------------------------

template<typename S>
inline static S &_write_json_df_index_(S &o, char value)  {

    if (std::isprint(value))  return (o << value);
    else  return (o << static_cast<int>(value));
}

// ----------------------------------------------------------------------------

template<typename S>
inline static S &_write_json_df_index_(S &o, unsigned char value)  {

    if (std::isprint(value))  return (o << value);
    else  return (o << static_cast<unsigned int>(value));
}

// ----------------------------------------------------------------------------

inline static void
_get_token_from_file_(std::istream &file,
                      char delim,
                      std::string &value,
                      char alt_delim = '\0') {

    std::streambuf  *rdbuf { file.rdbuf() };
    int             ch;

    value.clear();
    while ((ch = rdbuf->sbumpc()) != std::char_traits<char>::eof())  {
        const char  c { static_cast<char>(ch) };

        if (c == delim)  { break; }
        else if (c == alt_delim)  { rdbuf->sungetc(); break; }
        else  { value += c; }
    }
}

// ----------------------------------------------------------------------------

inline static void
_get_token_from_string_(std::string &str,
                        std::size_t &str_idx,
                        char delim,
                        std::string &value)  {

    std::size_t idx { 0 };

    for (const auto s : str | std::views::drop(str_idx))  {
        idx += 1;
        if (s == delim)  break;
        else  [[likely]]  value += s;
    }
    str_idx += idx;
}

// ----------------------------------------------------------------------------

inline static std::pair<std::string, double>
_get_str_dbl_pair_from_value_(const char *value)  {

    using val_t = std::pair<std::string, double>;

    std::size_t vcnt { 0 };
    val_t       data { "", std::numeric_limits<double>::quiet_NaN() };

    while (value[vcnt] && value[vcnt] != '<')  ++vcnt;
    if (! value[vcnt])  return (data);
    vcnt += 1;  // skip <

    std::string buffer;

    while (value[vcnt] && value[vcnt] != ':')
        buffer += value[vcnt++];
    if (! value[vcnt])  return (data);
    data.first = buffer;
    vcnt += 1;  // skip :

    buffer.clear();
    while (value[vcnt] && value[vcnt] != '>')
        buffer += value[vcnt++];
    if (! value[vcnt] || buffer.empty())  return (data);
    data.second = _str_to_fp_<double>(buffer);

    return (data);
}

// ----------------------------------------------------------------------------

inline static std::pair<double, double>
_get_dbl_dbl_pair_from_value_(const char *value)  {

    using val_t = std::pair<double, double>;

    std::size_t vcnt { 0 };
    val_t       data {
        std::numeric_limits<double>::quiet_NaN(),
        std::numeric_limits<double>::quiet_NaN()
    };

    while (value[vcnt] && value[vcnt] != '<')  ++vcnt;
    if (! value[vcnt])  return (data);
    vcnt += 1;  // skip <

    char        buffer[2048];
    std::size_t bcnt { 0 };

    buffer[0] = '\0';
    while (value[vcnt] && value[vcnt] != ':')
        buffer[bcnt++] = value[vcnt++];
    if (! value[vcnt]) return (data);
    buffer[bcnt] = '\0';
    if (buffer[0])
        data.first = std::strtod(buffer, nullptr);
    vcnt += 1;  // skip :

    bcnt = 0;
    buffer[0] = '\0';
    while (value[vcnt] && value[vcnt] != '>')
        buffer[bcnt++] = value[vcnt++];
    if (! value[vcnt] || buffer[0] == '\0')  return (data);
    buffer[bcnt] = '\0';
    data.second = std::strtod(buffer, nullptr);

    return (data);
}

// ----------------------------------------------------------------------------

inline static std::pair<std::string, std::string>
_get_str_str_pair_from_value_(const char *value)  {

    using val_t = std::pair<std::string, std::string>;

    std::size_t vcnt { 0 };
    val_t       data { "", "" };

    while (value[vcnt] && value[vcnt] != '<')  ++vcnt;
    if (! value[vcnt])  return (data);
    vcnt += 1;  // skip <

    std::string buffer;

    while (value[vcnt] && value[vcnt] != ':')
        buffer += value[vcnt++];
    if (! value[vcnt])  return (data);
    data.first = buffer;
    vcnt += 1;  // skip :

    buffer.clear();
    while (value[vcnt] && value[vcnt] != '>')
        buffer += value[vcnt++];
    if (! value[vcnt] || buffer.empty())  return (data);
    data.second = std::move(buffer);

    return (data);
}

// ----------------------------------------------------------------------------

inline static std::vector<double>
_get_dbl_vec_from_value_(const char *value)  {

    using vec_t = std::vector<double>;

    std::size_t vcnt { 0 };
    char        buffer[128];

    while (value[vcnt] != '[')  {
        buffer[vcnt] = value[vcnt];
        vcnt += 1;
    }
    buffer[vcnt] = '\0';

    vec_t       data;
    std::size_t bcnt;

    data.reserve(std::strtol(buffer, nullptr, 10));
    vcnt += 1;  // skip [
    while (value[vcnt] && value[vcnt] != ']')  {
        bcnt = 0;
        while (value[vcnt] != '|' && value[vcnt] != ']')
            buffer[bcnt++] = value[vcnt++];
        buffer[bcnt] = '\0';
        data.push_back(std::strtod(buffer, nullptr));
        vcnt += 1;  // skip separator
    }
    return (data);
}

// ----------------------------------------------------------------------------

inline static std::vector<std::string>
_get_str_vec_from_value_(const char *value)  {

    using vec_t = std::vector<std::string>;

    std::size_t vcnt { 0 };
    std::string buffer;

    while (value[vcnt] != '[')  buffer += value[vcnt++];

    vec_t   data;

    data.reserve(std::strtol(buffer.c_str(), nullptr, 10));
    vcnt += 1;  // skip [
    while (value[vcnt] && value[vcnt] != ']')  {
        buffer.clear();
        while (value[vcnt] != '|' && value[vcnt] != ']')
            buffer += value[vcnt++];
        data.push_back(buffer);
        vcnt += 1;  // skip separator
    }
    return (data);
}

// ----------------------------------------------------------------------------

inline static std::set<double>
_get_dbl_set_from_value_(const char *value)  {

    using set_t = typename std::set<double>;

    std::size_t vcnt { 0 };
    char        buffer[128];

    while (value[vcnt] != '[')  {
        buffer[vcnt] = value[vcnt];
        vcnt += 1;
    }
    buffer[vcnt] = '\0';  // That is the count which is useless for sets

    set_t       data;
    std::size_t bcnt;

    vcnt += 1;  // skip [
    while (value[vcnt] && value[vcnt] != ']')  {
        bcnt = 0;
        while (value[vcnt] != '|' && value[vcnt] != ']')
            buffer[bcnt++] = value[vcnt++];
        buffer[bcnt] = '\0';
        data.insert(std::strtod(buffer, nullptr));
        vcnt += 1;  // skip separator
    }
    return (data);
}

// ----------------------------------------------------------------------------

inline static std::set<std::string>
_get_str_set_from_value_(const char *value)  {

    using set_t = typename std::set<std::string>;

    std::size_t vcnt { 0 };
    std::string buffer;

    while (value[vcnt] != '[')  vcnt += 1;  // The count is useless for sets

    set_t   data;

    vcnt += 1;  // skip [
    while (value[vcnt] && value[vcnt] != ']')  {
        buffer.clear();
        while (value[vcnt] != '|' && value[vcnt] != ']')
            buffer += value[vcnt++];
        data.insert(buffer);
        vcnt += 1;  // skip separator
    }
    return (data);
}

// ----------------------------------------------------------------------------

template<typename MAP>
inline static MAP
_get_str_dbl_map_from_value_(const char *value)  {

    using map_t = MAP;
    using unomap_t = std::unordered_map<std::string, double>;

    std::size_t vcnt { 0 };
    std::string buffer;

    while (value[vcnt] != '{')
        buffer += value[vcnt++];

    map_t   data;

    if constexpr (std::is_base_of_v<unomap_t, map_t>)
        data.reserve(std::strtol(buffer.c_str(), nullptr, 10));
    vcnt += 1;  // skip {
    while (value[vcnt] && value[vcnt] != '}')  {
        buffer.clear();
        while (value[vcnt] != ':')
            buffer += value[vcnt++];
        vcnt += 1;  // skip :

        std::string key = std::move(buffer);

        buffer.clear();
        while (value[vcnt] != '|' && value[vcnt] != '}')
            buffer += value[vcnt++];

        const double    local_value { _str_to_fp_<double>(buffer) };

        data.emplace(std::make_pair(std::move(key), local_value));
        vcnt += 1;  // skip separator
    }
    return (data);
}

// ----------------------------------------------------------------------------

template<typename S, typename T>
inline static S &
_write_csv_df_header_(S &o,
                      const char *col_name,
                      std::size_t col_size,
                      const char *dt_format = nullptr)  {

    o << col_name << ':' << col_size << ':';

    if (! dt_format) [[likely]]  {
        const auto  &citer { _typeinfo_name_.find(typeid(T)) };

        if (citer != _typeinfo_name_.end()) [[likely]]
            o << '<' << citer->second << '>';
        else
            o << "<N/A>";
    }
    else  {
        o << '<' << dt_format << '>';
    }
    return (o);
}

// ----------------------------------------------------------------------------

template<typename S, typename T>
inline static S &
_write_json_df_header_(S &o, const char *col_name, std::size_t col_size)  {

    o << '"' << col_name << "\":{\"N\":" << col_size << ',';

    const auto  &citer { _typeinfo_name_.find(typeid(T)) };

    if (citer != _typeinfo_name_.end()) [[likely]]
        o << "\"T\":\"" << citer->second << "\",";
    else
        o << "\"T\":\"N/A\",";
    return (o);
}

// ----------------------------------------------------------------------------

template<typename S, typename T>
inline static S &_write_csv_df_index_(S &o, const T &value)  {

    return (o << value);
}

// ----------------------------------------------------------------------------

template<typename S>
inline static S &
_write_csv_df_index_(S &o, const DateTime &value, DT_FORMAT format)  {

    String128   buffer;

    value.date_to_str(format, buffer);
    return (o << buffer);
}

// ----------------------------------------------------------------------------

template<typename S>
inline static S &_write_csv_df_index_(S &o, char value)  {

    if (std::isprint(value))  return (o << value);
    else  return (o << static_cast<int>(value));
}

// ----------------------------------------------------------------------------

template<typename S>
inline static S &_write_csv_df_index_(S &o, unsigned char value)  {

    if (std::isprint(value))  return (o << value);
    else  return (o << static_cast<unsigned int>(value));
}

// ----------------------------------------------------------------------------

template<typename T>
inline constexpr bool   _csv_fast_fp_v_ {
    std::is_same_v<T, float> || std::is_same_v<T, double>
};

// --------------------------------------

// Writes the value the same way _write_csv_df_index_() does, but when plain
// is true (see _is_plain_fmt_stream_()), integers and float/double are
// formatted with std::to_chars.
//
template<typename S, typename T>
inline static S &_write_csv_df_value_(S &o, const T &value, bool plain)  {

    if constexpr ((std::is_integral_v<T> || _csv_fast_fp_v_<T>) &&
                  (! std::is_same_v<T, char>) &&
                  (! std::is_same_v<T, unsigned char>) &&
                  (! std::is_same_v<T, bool>))  {
        if (plain) [[likely]]  {
            char                    buf[512];
            std::to_chars_result    res;

            if constexpr (_csv_fast_fp_v_<T>)
                res = std::to_chars(buf, buf + sizeof(buf),
                                    value,
                                    std::chars_format::general,
                                    static_cast<int>(o.precision()));
            else
                res = std::to_chars(buf, buf + sizeof(buf), value);

            if (res.ec == std::errc { }) [[likely]]  {
                o.write(buf, res.ptr - buf);
                return (o);
            }
        }
    }
    return (_write_csv_df_index_(o, value));
}

// ----------------------------------------------------------------------------

// The binary format stores the length of each string in 16 bits.
//
template<typename STR>
inline static uint16_t
_binary_str_size_(const STR &str)  {

    const auto  str_sz { str.size() };

    if (str_sz > std::numeric_limits<uint16_t>::max()) [[unlikely]]
        throw DataFrameError("_binary_str_size_(): ERROR: A string longer "
                             "than 65535 characters cannot be written in "
                             "binary format");

    return (static_cast<uint16_t>(str_sz));
}

// ----------------------------------------------------------------------------

template<typename STRM, typename V>
inline static void
_write_binary_common_(STRM &strm,
                      [[maybe_unused]] const V &vec,
                      std::size_t start_row,
                      std::size_t end_row)  {

    using VecType = typename std::remove_reference<V>::type;
    using ValueType = typename VecType::value_type;

    char        buffer[32];
    const auto  &citer { _typeinfo_name_.find(typeid(ValueType)) };

    if (citer != _typeinfo_name_.end()) [[likely]]
        std::strncpy(buffer, citer->second, sizeof(buffer) - 1);
    else
        std::strncpy(buffer, "N/A", sizeof(buffer) - 1);
    strm.write(buffer, sizeof(buffer));

    const uint64_t  vec_size { end_row - start_row };

    strm.write(reinterpret_cast<const char *>(&vec_size), sizeof(vec_size));
    return;
}

// ----------------------------------------------------------------------------

template<typename STRM, typename V>
inline static STRM &
_write_binary_string_(STRM &strm,
                      const V &str_vec,
                      std::size_t start_row,
                      std::size_t end_row)  {

    _write_binary_common_(strm, str_vec, start_row, end_row);

    // It is better for compression, if you write the alike data together
    //
    for (uint64_t i { start_row }; i < end_row; ++i)  {
        const uint16_t  str_sz { _binary_str_size_(str_vec[i]) };

        strm.write(reinterpret_cast<const char *>(&str_sz), sizeof(str_sz));
    }
    for (uint64_t i { start_row }; i < end_row; ++i)  {
        const auto  &str { str_vec[i] };

        strm.write(str.data(), str.size() * sizeof(char));
    }

    return (strm);
}

// ----------------------------------------------------------------------------

template<typename STRM, typename V>
inline static STRM &
_write_binary_data_(STRM &strm,
                    const V &vec,
                    std::size_t start_row,
                    std::size_t end_row)  {

    using VecType = typename std::remove_reference<V>::type;
    using ValueType = typename VecType::value_type;

    _write_binary_common_(strm, vec, start_row, end_row);

    if constexpr (std::is_same_v<ValueType, bool>)  {
        for (uint64_t i { start_row }; i < end_row; ++i)  {
            const bool  bval { vec[i] };

            strm.write(reinterpret_cast<const char *>(&bval), sizeof(bool));
        }
    }
    else  {
        // Views don't have the data() method
        //
        constexpr bool  has_data_method =
            requires(const VecType &v)  { v.data(); };

        if constexpr (has_data_method)  {
            strm.write(reinterpret_cast<const char *>(vec.data() + start_row),
                       (end_row - start_row) * sizeof(ValueType));
        }
        else  {
            for (uint64_t i = start_row; i < end_row; ++i)
                strm.write(reinterpret_cast<const char *>(&(vec[i])),
                           sizeof(ValueType));
        }
    }

    return (strm);
}

// ----------------------------------------------------------------------------

template<typename STRM, typename V>
inline static STRM &
_write_binary_datetime_(STRM &strm,
                        const V &dt_vec,
                        std::size_t start_row,
                        std::size_t end_row)  {

    _write_binary_common_(strm, dt_vec, start_row, end_row);

    for (uint64_t i { start_row }; i < end_row; ++i)  {
        const double    val { static_cast<double>(dt_vec[i]) };

        strm.write(reinterpret_cast<const char *>(&val), sizeof(val));
    }

    return (strm);
}

// ----------------------------------------------------------------------------

// Vector of std::pair<std::string, double>
//
template<typename STRM, typename V>
inline static STRM &
_write_binary_str_dbl_pair_(STRM &strm,
                            const V &p_vec,
                            std::size_t start_row,
                            std::size_t end_row)  {

    _write_binary_common_(strm, p_vec, start_row, end_row);

    for (uint64_t i { start_row }; i < end_row; ++i)  {
        const uint16_t  str_sz { _binary_str_size_(p_vec[i].first) };

        strm.write(reinterpret_cast<const char *>(&str_sz), sizeof(str_sz));
    }
    for (uint64_t i { start_row }; i < end_row; ++i)  {
        const auto  &str { p_vec[i].first };

        strm.write(str.data(), str.size() * sizeof(char));
        strm.write(reinterpret_cast<const char *>(&(p_vec[i].second)),
                   sizeof(double));
    }

    return (strm);
}

// ----------------------------------------------------------------------------

// Vector of std::pair<std::string, std::string>
//
template<typename STRM, typename V>
inline static STRM &
_write_binary_str_str_pair_(STRM &strm,
                            const V &p_vec,
                            std::size_t start_row,
                            std::size_t end_row)  {

    _write_binary_common_(strm, p_vec, start_row, end_row);

    for (uint64_t i { start_row }; i < end_row; ++i)  {
        const uint16_t  str_sz1 { _binary_str_size_(p_vec[i].first) };
        const uint16_t  str_sz2 { _binary_str_size_(p_vec[i].second) };

        strm.write(reinterpret_cast<const char *>(&str_sz1), sizeof(str_sz1));
        strm.write(reinterpret_cast<const char *>(&str_sz2), sizeof(str_sz2));
    }
    for (uint64_t i { start_row }; i < end_row; ++i)  {
        const auto  &str1 { p_vec[i].first };
        const auto  &str2 { p_vec[i].second };

        strm.write(str1.data(), str1.size() * sizeof(char));
        strm.write(str2.data(), str2.size() * sizeof(char));
    }

    return (strm);
}

// ----------------------------------------------------------------------------

// Vector of std::pair<double, double>
//
template<typename STRM, typename V>
inline static STRM &
_write_binary_dbl_dbl_pair_(STRM &strm,
                            const V &p_vec,
                            std::size_t start_row,
                            std::size_t end_row)  {

    _write_binary_common_(strm, p_vec, start_row, end_row);

    for (uint64_t i { start_row }; i < end_row; ++i)  {
        strm.write(reinterpret_cast<const char *>(&(p_vec[i].first)),
                   sizeof(double));
        strm.write(reinterpret_cast<const char *>(&(p_vec[i].second)),
                   sizeof(double));
    }

    return (strm);
}

// ----------------------------------------------------------------------------

// Vector of double vectors
//
template<typename STRM, typename V>
inline static STRM &
_write_binary_dbl_vec_(STRM &strm,
                       const V &vecs,
                       std::size_t start_row,
                       std::size_t end_row)  {

    _write_binary_common_(strm, vecs, start_row, end_row);

    for (uint64_t i { start_row }; i < end_row; ++i)
        _write_binary_data_(strm, vecs[i], 0, vecs[i].size());

    return (strm);
}

// ----------------------------------------------------------------------------

// Vector of string vectors
//
template<typename STRM, typename V>
inline static STRM &
_write_binary_str_vec_(STRM &strm,
                       const V &vecs,
                       std::size_t start_row,
                       std::size_t end_row)  {

    _write_binary_common_(strm, vecs, start_row, end_row);

    for (uint64_t i { start_row }; i < end_row; ++i)
        _write_binary_string_(strm, vecs[i], 0, vecs[i].size());

    return (strm);
}

// ----------------------------------------------------------------------------

// Vector of double sets
//
template<typename STRM, typename S>
inline static STRM &
_write_binary_dbl_set_(STRM &strm,
                       const S &dbl_sets,
                       std::size_t start_row,
                       std::size_t end_row)  {

    _write_binary_common_(strm, dbl_sets, start_row, end_row);

    for (uint64_t i { start_row }; i < end_row; ++i)  {
        const uint64_t  sz { dbl_sets[i].size() };

        strm.write(reinterpret_cast<const char *>(&sz), sizeof(sz));
        for (const double val : dbl_sets[i])
            strm.write(reinterpret_cast<const char *>(&val), sizeof(val));
    }

    return (strm);
}

// ----------------------------------------------------------------------------

// Vector of string sets
//
template<typename STRM, typename S>
inline static STRM &
_write_binary_str_set_(STRM &strm,
                       const S &str_sets,
                       std::size_t start_row,
                       std::size_t end_row)  {

    _write_binary_common_(strm, str_sets, start_row, end_row);

    for (uint64_t i { start_row }; i < end_row; ++i)  {
        const uint64_t  sz { str_sets[i].size() };

        strm.write(reinterpret_cast<const char *>(&sz), sizeof(sz));
        for (const auto &str : str_sets[i])  {
            const uint16_t  str_sz { _binary_str_size_(str) };

            strm.write(reinterpret_cast<const char *>(&str_sz),
                       sizeof(str_sz));
        }

        for (const auto &str : str_sets[i])
            strm.write(str.data(), str.size() * sizeof(char));
    }

    return (strm);
}

// ----------------------------------------------------------------------------

// Vector of string to double [unordered] maps
//
template<typename STRM, typename M>
inline static STRM &
_write_binary_str_dbl_map_(STRM &strm,
                           const M &sd_maps,
                           std::size_t start_row,
                           std::size_t end_row)  {

    _write_binary_common_(strm, sd_maps, start_row, end_row);

    for (uint64_t i { start_row }; i < end_row; ++i)  {
        const uint64_t  sz { sd_maps[i].size() };

        strm.write(reinterpret_cast<const char *>(&sz), sizeof(sz));
        for (const auto &[str, dbl] : sd_maps[i])  {
            const uint16_t  str_sz { _binary_str_size_(str) };

            strm.write(reinterpret_cast<const char *>(&str_sz),
                       sizeof(str_sz));
        }

        for (const auto &[str, dbl] : sd_maps[i])  {
            strm.write(str.data(), str.size() * sizeof(char));
            strm.write(reinterpret_cast<const char *>(&dbl), sizeof(double));
        }
    }

    return (strm);
}

// ----------------------------------------------------------------------------

template<typename STRM>
inline static uint64_t
_read_binary_common_(STRM &strm, bool needs_flipping, std::size_t start_row)  {

    uint64_t    vec_size { 0 };

    strm.read(reinterpret_cast<char *>(&vec_size), sizeof(vec_size));
    if (needs_flipping)
        vec_size =
            SwapBytes<decltype(vec_size), sizeof(vec_size)>{ }(vec_size);

    if (start_row > vec_size)  {
        String1K    err;

        err.printf("_read_binary_common_(): ERROR: start_row %lu > "
                   "vec_size %lu",
                   start_row, vec_size);
        throw DataFrameError(err.c_str());
    }

    return (vec_size);
}
// ----------------------------------------------------------------------------

template<typename STR_T, typename STRM, typename V>
inline static STRM &
_read_binary_string_(STRM &strm,
                     V &str_vec,
                     bool needs_flipping,
                     std::size_t start_row,
                     std::size_t num_rows)  {

    const uint64_t          vec_size {
        _read_binary_common_(strm, needs_flipping, start_row)
    };
    std::vector<uint16_t>   sizes (vec_size, 0);

    strm.read(reinterpret_cast<char *>(sizes.data()),
              vec_size * sizeof(uint16_t));
    if (needs_flipping)  {
        SwapBytes<uint16_t, sizeof(uint16_t)>   swaper { };

        for (auto &s : sizes)  s = swaper(s);
    }

    const uint64_t  read_end {
        (num_rows == std::numeric_limits<std::size_t>::max() ||
         (start_row + num_rows) > vec_size)
            ? vec_size : uint64_t(start_row + num_rows)
    };

    // The strings are variable size, but all the sizes are known. So the rows
    // before and after the window are skipped with one seek each, instead of
    // one seek per row.
    //
    uint64_t    skip_before { 0 };
    uint64_t    skip_after { 0 };

    for (uint64_t i { 0 }; i < start_row; ++i)  skip_before += sizes[i];
    for (uint64_t i { read_end }; i < vec_size; ++i)  skip_after += sizes[i];

    if (skip_before)  strm.seekg(skip_before, std::ios_base::cur);
    str_vec.reserve(read_end - start_row);
    for (uint64_t i { start_row }; i < read_end; ++i)  {
        STR_T   str(std::size_t(sizes[i]), 0);

        strm.read(str.data(), sizes[i] * sizeof(char));
        str_vec.emplace_back(std::move(str));
    }
    if (skip_after)  strm.seekg(skip_after, std::ios_base::cur);

    return (strm);
}

// ----------------------------------------------------------------------------

template<typename STRM, typename V>
inline static STRM &
_read_binary_data_(STRM &strm,
                   V &vec,
                   bool needs_flipping,
                   std::size_t start_row,
                   std::size_t num_rows)  {

    using VecType = typename std::remove_reference<V>::type;
    using ValueType = typename VecType::value_type;

    const uint64_t  vec_size {
        _read_binary_common_(strm, needs_flipping, start_row)
    };
    const uint64_t  read_end {
        (num_rows == std::numeric_limits<std::size_t>::max() ||
         (start_row + num_rows) > vec_size)
            ? vec_size : uint64_t(start_row + num_rows)
    };

    strm.seekg(start_row * sizeof(ValueType), std::ios_base::cur);
    if constexpr (std::is_same_v<ValueType, bool>)  {
        vec.reserve(read_end - start_row);
        for (uint64_t i { start_row }; i < read_end; ++i)  {
            bool    val;

            strm.read(reinterpret_cast<char *>(&val), sizeof(val));
            vec.push_back(val);
        }
    }
    else  {
        vec.resize(read_end - start_row);
        strm.read(reinterpret_cast<char *>(vec.data()),
                  (read_end -  start_row) * sizeof(ValueType));
        if (needs_flipping)  flip_endianness(vec);
    }

    strm.seekg((vec_size - read_end) * sizeof(ValueType), std::ios_base::cur);
    return (strm);
}

// ----------------------------------------------------------------------------

template<typename STRM, typename V>
inline static STRM &
_read_binary_datetime_(STRM &strm,
                       V &dt_vec,
                       bool needs_flipping,
                       std::size_t start_row,
                       std::size_t num_rows)  {

    using ValueType = double;

    const uint64_t  vec_size {
        _read_binary_common_(strm, needs_flipping, start_row)
    };
    const uint64_t  read_end {
        (num_rows == std::numeric_limits<std::size_t>::max() ||
         (start_row + num_rows) > vec_size)
            ? vec_size : uint64_t(start_row + num_rows)
    };

    strm.seekg(start_row * sizeof(ValueType), std::ios_base::cur);

    SwapBytes<ValueType, sizeof(ValueType)>   swaper { };

    dt_vec.reserve(read_end - start_row);
    for (uint64_t i { start_row }; i < read_end; ++i)  {
        ValueType   val { 0 };

        strm.read(reinterpret_cast<char *>(&val), sizeof(val));
        if (needs_flipping)  val = swaper(val);

        DateTime                        dt;
        const DateTime::EpochType       tm {
            static_cast<DateTime::EpochType>(val)
        };
        const DateTime::NanosecondType  nano {
            static_cast<DateTime::NanosecondType>(
                (val - static_cast<ValueType>(tm)) * 1'000'000'000.0)
        };

        dt.set_time(tm, nano);
        dt_vec.emplace_back(dt);
    }

    strm.seekg((vec_size - read_end) * sizeof(ValueType), std::ios_base::cur);
    return (strm);
}

// ----------------------------------------------------------------------------

// Vector of std::pair<std::string, double>
//
template<typename STRM, typename V>
inline static STRM &
_read_binary_str_dbl_pair_(STRM &strm,
                           V &p_vec,
                           bool needs_flipping,
                           std::size_t start_row,
                           std::size_t num_rows)  {

    const uint64_t          vec_size {
        _read_binary_common_(strm, needs_flipping, start_row)
    };
    std::vector<uint16_t>   str_sizes(vec_size, 0);

    strm.read(reinterpret_cast<char *>(str_sizes.data()),
              vec_size * sizeof(uint16_t));
    if (needs_flipping)  {
        SwapBytes<uint16_t, sizeof(uint16_t)>   swaper { };

        for (auto &s : str_sizes)  s = swaper(s);
    }

    const uint64_t  read_end {
        (num_rows == std::numeric_limits<std::size_t>::max() ||
         (start_row + num_rows) > vec_size)
            ? vec_size : uint64_t(start_row + num_rows)
    };

    // Every row is a string followed by a double. Skip the rows before and
    // after the window with one seek each.
    //
    uint64_t    skip_before { 0 };
    uint64_t    skip_after { 0 };

    for (uint64_t i { 0 }; i < start_row; ++i)
        skip_before += str_sizes[i] + sizeof(double);
    for (uint64_t i { read_end }; i < vec_size; ++i)
        skip_after += str_sizes[i] + sizeof(double);

    if (skip_before)  strm.seekg(skip_before, std::ios_base::cur);
    p_vec.reserve(read_end - start_row);
    for (uint64_t i { start_row }; i < read_end; ++i)  {
        std::string str(std::size_t(str_sizes[i]), 0);
        double      val { 0 };

        strm.read(str.data(), str_sizes[i] * sizeof(char));
        strm.read(reinterpret_cast<char *>(&val), sizeof(val));
        if (needs_flipping)  val = SwapBytes<double, sizeof(val)>{ }(val);
        p_vec.emplace_back(std::move(str), std::move(val));
    }
    if (skip_after)  strm.seekg(skip_after, std::ios_base::cur);

    return (strm);
}

// ----------------------------------------------------------------------------

// Vector of std::pair<std::string, std::string>
//
template<typename STRM, typename V>
inline static STRM &
_read_binary_str_str_pair_(STRM &strm,
                           V &p_vec,
                           bool needs_flipping,
                           std::size_t start_row,
                           std::size_t num_rows)  {

    const uint64_t          vec_size {
        _read_binary_common_(strm, needs_flipping, start_row)
    };
    std::vector<uint16_t>   str_sizes(vec_size * 2, 0);

    strm.read(reinterpret_cast<char *>(str_sizes.data()),
              vec_size * 2 * sizeof(uint16_t));
    if (needs_flipping)  {
        SwapBytes<uint16_t, sizeof(uint16_t)>   swaper { };

        for (auto &s : str_sizes)  s = swaper(s);
    }

    const uint64_t  read_end {
        (num_rows == std::numeric_limits<std::size_t>::max() ||
         (start_row + num_rows) > vec_size)
            ? vec_size : uint64_t(start_row + num_rows)
    };
    std::size_t     sizes_idx { 0 };

    p_vec.reserve(read_end - start_row);
    for (uint64_t i { 0 }; i < vec_size; ++i, sizes_idx += 2)  {
        if (i >= start_row && i < read_end) [[likely]]  {
            std::string str1(std::size_t(str_sizes[sizes_idx]), 0);
            std::string str2(std::size_t(str_sizes[sizes_idx + 1]), 0);

            strm.read(str1.data(), str_sizes[sizes_idx] * sizeof(char));
            strm.read(str2.data(), str_sizes[sizes_idx + 1] * sizeof(char));
            p_vec.emplace_back(std::move(str1), std::move(str2));
        }
        else
            strm.seekg(str_sizes[sizes_idx] + str_sizes[sizes_idx + 1],
                       std::ios_base::cur);
    }

    return (strm);
}

// ----------------------------------------------------------------------------

// Vector of std::pair<double, double>
//
template<typename STRM, typename V>
inline static STRM &
_read_binary_dbl_dbl_pair_(STRM &strm,
                           V &p_vec,
                           bool needs_flipping,
                           std::size_t start_row,
                           std::size_t num_rows)  {

    const uint64_t  vec_size {
        _read_binary_common_(strm, needs_flipping, start_row)
    };
    const uint64_t  read_end {
        (num_rows == std::numeric_limits<std::size_t>::max() ||
         (start_row + num_rows) > vec_size)
            ? vec_size : uint64_t(start_row + num_rows)
    };

    p_vec.reserve(read_end - start_row);
    for (uint64_t i { 0 }; i < vec_size; ++i)  {
        if (i >= start_row && i < read_end) [[likely]]  {
            double      val[2];

            strm.read(reinterpret_cast<char *>(val), sizeof(double) * 2);
            if (needs_flipping)  {
                val[0] = SwapBytes<double, sizeof(double)> { }(val[0]);
                val[1] = SwapBytes<double, sizeof(double)> { }(val[1]);
            }
            p_vec.emplace_back(val[0], val[1]);
        }
        else
            strm.seekg(sizeof(double) * 2, std::ios_base::cur);
    }

    return (strm);
}

// ----------------------------------------------------------------------------

// Vector of std::vector<double>
//
template<typename STRM, typename V>
inline static STRM &
_read_binary_dbl_vec_(STRM &strm,
                      V &vec,
                      bool needs_flipping,
                      std::size_t start_row,
                      std::size_t num_rows)  {

    using VecType = typename std::remove_reference<V>::type;
    using ValueType = typename VecType::value_type;

    const uint64_t  vec_size {
        _read_binary_common_(strm, needs_flipping, start_row)
    };
    const uint64_t  read_end {
        (num_rows == std::numeric_limits<std::size_t>::max() ||
         (start_row + num_rows) > vec_size)
            ? vec_size : uint64_t(start_row + num_rows)
    };

    vec.reserve(read_end - start_row);
    for (uint64_t i { 0 }; i < vec_size; ++i)  {
        // Skip type name
        //
        strm.seekg(32 * sizeof(char), std::ios_base::cur);

        if (i >= start_row && i < read_end) [[likely]]  {
            ValueType   dbl_vec;

            _read_binary_data_(strm, dbl_vec, needs_flipping,
                               0, std::numeric_limits<std::size_t>::max());
            vec.push_back(std::move(dbl_vec));
        }
        else  {  // Skip the data
            const uint64_t  inner_vec_size {
                _read_binary_common_(strm, needs_flipping, 0)
            };

            strm.seekg(inner_vec_size * sizeof(double), std::ios_base::cur);
        }
    }
    return (strm);
}

// ----------------------------------------------------------------------------

// Vector of std::vector<std::string>
//
template<typename STRM, typename V>
inline static STRM &
_read_binary_str_vec_(STRM &strm,
                      V &vec,
                      bool needs_flipping,
                      std::size_t start_row,
                      std::size_t num_rows)  {

    using VecType = typename std::remove_reference<V>::type;
    using ValueType = typename VecType::value_type;

    const uint64_t  vec_size {
        _read_binary_common_(strm, needs_flipping, start_row)
    };
    const uint64_t  read_end {
        (num_rows == std::numeric_limits<std::size_t>::max() ||
         (start_row + num_rows) > vec_size)
            ? vec_size : uint64_t(start_row + num_rows)
    };
    ValueType       str_vec;

    vec.reserve(read_end - start_row);
    for (uint64_t i { 0 }; i < vec_size; ++i)  {
        // Skip type name
        //
        strm.seekg(32 * sizeof(char), std::ios_base::cur);

        str_vec.clear();
        _read_binary_string_<std::string>(
            strm, str_vec, needs_flipping, 0,
            std::numeric_limits<std::size_t>::max());
        if (i >= start_row && i < read_end) [[likely]]
            vec.push_back(std::move(str_vec));
    }
    return (strm);
}

// ----------------------------------------------------------------------------

// Vector of std::set<double>
//
template<typename STRM, typename V>
inline static STRM &
_read_binary_dbl_set_(STRM &strm,
                      V &set_vec,
                      bool needs_flipping,
                      std::size_t start_row,
                      std::size_t num_rows)  {

    using VecType = typename std::remove_reference<V>::type;
    using ValueType = typename VecType::value_type;

    const uint64_t                          vec_size {
        _read_binary_common_(strm, needs_flipping, start_row)
    };
    const uint64_t                          read_end {
        (num_rows == std::numeric_limits<std::size_t>::max() ||
         (start_row + num_rows) > vec_size)
            ? vec_size : uint64_t(start_row + num_rows)
    };
    SwapBytes<uint64_t, sizeof(uint64_t)>   int_swaper { };
    SwapBytes<double, sizeof(double)>       dbl_swaper { };

    set_vec.reserve(read_end - start_row);
    for (uint64_t i { 0 }; i < vec_size; ++i)  {
        uint64_t    set_size { 0 };

        strm.read(reinterpret_cast<char *>(&set_size), sizeof(set_size));
        if (needs_flipping)  set_size = int_swaper(set_size);

        if (i >= start_row && i < read_end) [[likely]]  {
            ValueType   dbl_set;

            for (uint64_t i { 0 }; i < set_size; ++i)   {
                double  val { 0 };

                strm.read(reinterpret_cast<char *>(&val), sizeof(val));
                if (needs_flipping)  val = dbl_swaper(val);
                dbl_set.insert(val);
            }
            set_vec.push_back(std::move(dbl_set));
        }
        else  {  // Skip the data
            strm.seekg(set_size * sizeof(double), std::ios_base::cur);
        }
    }
    return (strm);
}

// ----------------------------------------------------------------------------

// Vector of std::set<std::string>
//
template<typename STRM, typename V>
inline static STRM &
_read_binary_str_set_(STRM &strm,
                      V &set_vec,
                      bool needs_flipping,
                      std::size_t start_row,
                      std::size_t num_rows)  {

    using VecType = typename std::remove_reference<V>::type;
    using ValueType = typename VecType::value_type;

    const uint64_t                          vec_size {
        _read_binary_common_(strm, needs_flipping, start_row)
    };
    const uint64_t                          read_end {
        (num_rows == std::numeric_limits<std::size_t>::max() ||
         (start_row + num_rows) > vec_size)
            ? vec_size : uint64_t(start_row + num_rows)
    };
    SwapBytes<uint64_t, sizeof(uint64_t)>   int_swaper { };

    set_vec.reserve(read_end - start_row);
    for (uint64_t i { 0 }; i < vec_size; ++i)  {
        uint64_t    set_size { 0 };

        strm.read(reinterpret_cast<char *>(&set_size), sizeof(set_size));
        if (needs_flipping)  set_size = int_swaper(set_size);

        std::vector<uint16_t>   sizes (set_size, 0);

        strm.read(reinterpret_cast<char *>(sizes.data()),
                  set_size * sizeof(uint16_t));
        if (needs_flipping)  flip_endianness(sizes);

        ValueType   str_set;

        for (auto sz : sizes)  {
            if (i >= start_row && i < read_end) [[likely]]  {
                std::string str (std::size_t(sz), 0);

                strm.read(str.data(), sz * sizeof(char));
                str_set.emplace(std::move(str));
            }
            else  // Skip the data
                strm.seekg(sz * sizeof(char), std::ios_base::cur);
        }
        set_vec.push_back(std::move(str_set));
    }
    return (strm);
}

// ----------------------------------------------------------------------------

// Vector of string to double [unordered] maps
//
template<typename STRM, typename V>
inline static STRM &
_read_binary_str_dbl_map_(STRM &strm,
                          V &map_vec,
                          bool needs_flipping,
                          std::size_t start_row,
                          std::size_t num_rows)  {

    using VecType = typename std::remove_reference<V>::type;
    using ValueType = typename VecType::value_type;

    const uint64_t                          vec_size {
        _read_binary_common_(strm, needs_flipping, start_row)
    };
    const uint64_t                          read_end {
        (num_rows == std::numeric_limits<std::size_t>::max() ||
         (start_row + num_rows) > vec_size)
            ? vec_size : uint64_t(start_row + num_rows)
    };
    SwapBytes<uint64_t, sizeof(uint64_t)>   int_swaper { };
    SwapBytes<double, sizeof(double)>       dbl_swaper { };

    map_vec.reserve(read_end - start_row);
    for (uint64_t i { 0 }; i < vec_size; ++i)  {
        uint64_t    map_size { 0 };

        strm.read(reinterpret_cast<char *>(&map_size), sizeof(map_size));
        if (needs_flipping)  map_size = int_swaper(map_size);

        std::vector<uint16_t>   sizes(map_size, 0);

        strm.read(reinterpret_cast<char *>(sizes.data()),
                  map_size * sizeof(uint16_t));
        if (needs_flipping)  flip_endianness(sizes);

        ValueType       str_dbl_map;
        constexpr bool  has_reserve_method =
            requires(ValueType &v)  { v.reserve(ValueType::size_type()); };

        if constexpr (has_reserve_method)  str_dbl_map.reserve(map_size);

        for (auto sz : sizes)  {
            if (i >= start_row && i < read_end) [[likely]]  {
                std::string str (std::size_t(sz), 0);
                double      val { 0 };

                strm.read(str.data(), sz * sizeof(char));
                strm.read(reinterpret_cast<char *>(&val), sizeof(val));
                if (needs_flipping)  val = dbl_swaper(val);
                str_dbl_map.emplace(std::move(str), val);
            }
            else  {  // Skip the data
                strm.seekg(sz * sizeof(char) + sizeof(double),
                           std::ios_base::cur);
            }
        }
        map_vec.push_back(std::move(str_dbl_map));
    }
    return (strm);
}

// ----------------------------------------------------------------------------

template<typename MA>
inline static typename std::remove_reference<MA>::type
_calc_centered_cov_(const MA &mat1, const MA &mat2, bool is_unbiased = true)  {

    using mat_t = typename std::remove_reference<MA>::type;

    mat_t   X;
    mat_t   Y;

    mat1.get_centered(X);
    mat2.get_centered(Y);

    mat_t       result { X.transpose2() * Y };
    const auto  denom {
        typename mat_t::value_type(is_unbiased ? X.rows() - 1 : X.rows())
    };

    if constexpr (result.orientation() == matrix_orient::column_major)  {
        for (long c { 0 }; c < result.cols(); ++c)
            for (long r { 0 }; r < result.rows(); ++r)
                result(r, c) /= denom;
    }
    else  {
        for (long r { 0 }; r < result.rows(); ++r)
            for (long c { 0 }; c < result.cols(); ++c)
                result(r, c) /= denom;
    }

    return (result);
}

// ----------------------------------------------------------------------------

//
// Specializing std::hash for tuples
//

// Code from boost
// Reciprocal of the golden ratio helps spread entropy and handles duplicates.
//
template<typename T>
inline void _hash_combine_(std::size_t &seed, T const &v)  {

    seed ^= std::hash<T>()(v) + 0x9e3779b9 + (seed << 6) + (seed >> 2);
}

// Recursive template code derived from Matthieu M.
//
template<typename Tuple, size_t I = std::tuple_size<Tuple>::value - 1>
struct  _hash_value_impl_  {

    static inline void apply(size_t &seed, Tuple const &in_tuple)  {

        _hash_value_impl_<Tuple, I - 1>::apply(seed, in_tuple);
        _hash_combine_(seed, std::get<I>(in_tuple));
    }
};

template<typename Tuple>
struct  _hash_value_impl_<Tuple, 0>  {

    static inline void apply(size_t &seed, Tuple const &in_tuple)  {

        _hash_combine_(seed, std::get<0>(in_tuple));
    }
};

struct  TupleHash  {

    template<typename ... TT>
    inline std::size_t operator()(std::tuple<TT ...> const &input) const  {

        std::size_t seed { 0 };

        _hash_value_impl_<std::tuple<TT ...>>::apply(seed, input);
        return (seed);
    }
};

// ----------------------------------------------------------------------------

template<typename T, typename V, typename BV>
static inline void
_sort_by_sorted_index_(T &to_be_sorted,
                       const V &sorting_idxs,
                       BV &done_vec,
                       size_t idx_s) {

    std::ranges::fill(done_vec, 0);
    for (std::size_t i { 0 }; i < idx_s; ++i) [[likely]]  {
        if (! done_vec[i]) [[likely]]  {
            done_vec[i] = 1;

            std::size_t prev_j { i };
            std::size_t j { sorting_idxs[i] };

            while (i != j) [[likely]]  {
                std::swap(to_be_sorted[prev_j], to_be_sorted[j]);
                done_vec[j] = 1;
                prev_j = j;
                j = sorting_idxs[j];
            }
        }
    }
}

// ----------------------------------------------------------------------------

template<typename T>
inline static std::string _to_string_(const T &value)  {

    std::stringstream   ss;

    ss << value;
    return (ss.str());
}

// ----------------------------------------------------------------------------

template<typename T>
inline static T _string_to_(const char *value)  {

    std::stringstream   ss { value };
    T                   ret;

    ss >> ret;
    return (ret);
}

// ----------------------------------------------------------------------------

// Same as _to_string_(), but distinct floating point values always produce
// distinct strings. The default 6 digits precision is kept whenever it is
// enough to reproduce the value
//
template<typename T>
inline static std::string
_to_unique_string_(const T &value,
                   std::stringstream &ss,
                   std::streamsize prc = 6)  {

    ss.str(std::string { });
    ss.clear();
    ss.precision(prc);
    ss << value;
    if constexpr (std::is_floating_point_v<T>)  {
        for (int prec { int(prc + 1) };
             prec <= std::numeric_limits<T>::max_digits10 &&
             _string_to_<T>(ss.str().c_str()) != value;
             ++prec)  {
            ss.str(std::string { });
            ss.precision(prec);
            ss << value;
        }
    }
    return (ss.str());
}

// ----------------------------------------------------------------------------

// Merges the sorted runs [i, i_end) and [j, j_end) into out and returns the
// number of inversions between them. left_end is the end of the whole left
// run, which is past i_end when this is only a segment of a bigger merge.
// If WRITE is false, it only counts and out is not touched.
//
template<bool WRITE, typename E, typename Comp>
static std::size_t
_inv_merge_(const E *i,
            const E *i_end,
            const E *j,
            const E *j_end,
            const E *left_end,
            E *out,
            Comp &comp)  {

    std::size_t inv_count { 0 };

    while (i != i_end && j != j_end)  {
        const E     x { *i };
        const E     y { *j };
        const bool  take_right { comp(y, x) };

        if constexpr (WRITE)  *out++ = take_right ? y : x;
        inv_count += std::size_t(left_end - i) & (std::size_t(0) - take_right);
        j += take_right;
        i += ! take_right;
    }

    // What is left of the right segment is inverted against everything in the
    // left run that comes after this segment
    //
    inv_count += std::size_t(j_end - j) * std::size_t(left_end - i);
    if constexpr (WRITE)  std::copy(j, j_end, std::copy(i, i_end, out));
    return (inv_count);
}

// ----------------------------------------------------------------------------

// Merges from[0, n / 2) and from[n / 2, n) into to, filling it from both ends
// at once. The two ends are independent, so the CPU runs them in parallel, and
// no bounds checks are needed. Returns the inversions between the two runs.
// Each element of the right run is counted exactly once, by whichever end
// places it.
//
template<typename E, typename Comp>
static std::size_t
_inv_merge_both_ends_(const E *from, std::size_t n, E *to, Comp &comp)  {

    const std::size_t   half { n / 2 };
    const E             *right { from + half };
    E                   *back { to + n };
    std::size_t         l { 0 };            // Taken from left at the front
    std::size_t         r { 0 };            // Taken from right at the front
    std::size_t         l_end { half };     // Left elements not taken at back
    std::size_t         r_end { n - half }; // Right elements not taken at back
    std::size_t         inv_count { 0 };

    for (std::size_t k { 0 }; k < half; ++k)  {
        const E     x { from[l] };
        const E     y { right[r] };
        const bool  take_right { comp(y, x) };

        to[k] = take_right ? y : x;
        inv_count += (half - l) & (std::size_t(0) - take_right);
        r += take_right;
        l += ! take_right;

        const E     u { from[l_end - 1] };
        const E     v { right[r_end - 1] };
        const bool  take_left { comp(v, u) };

        *--back = take_left ? u : v;
        inv_count += (half - l_end) & (std::size_t(0) - ! take_left);
        l_end -= take_left;
        r_end -= ! take_left;
    }

    if (n & 1)  {  // One element is left for the middle
        if (l < l_end)
            to[half] = from[l];
        else  {
            to[half] = right[r];
            inv_count += half - l_end;
        }
    }
    return (inv_count);
}

// ----------------------------------------------------------------------------

// Sorts data[0, n) in place and returns its number of inversions. buf must
// hold n / 2 elements. This is used when a comparison is likely to miss the
// cache (pointers, string views, user types). There a branching merge wins,
// because the CPU speculates past the misses.
//
template<typename E, typename Comp>
static std::size_t
_inv_half_buffer_sort_(E *data, E *buf, std::size_t n, Comp &comp)  {

    std::size_t inv_count { 0 };

    if (n <= 16)  {  // Insertion sort: every shift is one inversion
        for (std::size_t i { 1 }; i < n; ++i)  {
            const E     value { data[i] };
            std::size_t j { i };

            for (; j > 0 && comp(value, data[j - 1]); --j)
                data[j] = data[j - 1];
            data[j] = value;
            inv_count += i - j;
        }
        return (inv_count);
    }

    const std::size_t   half { n / 2 };

    inv_count += _inv_half_buffer_sort_(data, buf, half, comp);
    inv_count += _inv_half_buffer_sort_(data + half, buf, n - half, comp);
    if (! comp(data[half], data[half - 1]))  // Already in order
        return (inv_count);

    std::copy(data, data + half, buf);

    const E *i { buf };
    const E *i_end { buf + half };
    const E *j { data + half };
    const E *j_end { data + n };
    E       *out { data };

    while (i != i_end && j != j_end)  {
        if (comp(*j, *i))  {
            inv_count += std::size_t(i_end - i);
            *out++ = *j++;
        }
        else
            *out++ = *i++;
    }
    std::copy(i, i_end, out);  // The rest of right is already in place
    return (inv_count);
}

// ----------------------------------------------------------------------------

// Sorts data[0, n) and returns its number of inversions. The sorted sequence
// is left in buf if into_buf is true, otherwise in data. buf must hold n
// elements. This is used for arithmetic types.
//
template<typename E, typename Comp>
static std::size_t
_inv_merge_sort_(E *data, E *buf, std::size_t n, Comp &comp, bool into_buf)  {

    std::size_t inv_count { 0 };

    if (n <= 16)  {  // Insertion sort: every shift is one inversion
        for (std::size_t i { 1 }; i < n; ++i)  {
            const E     value { data[i] };
            std::size_t j { i };

            for (; j > 0 && comp(value, data[j - 1]); --j)
                data[j] = data[j - 1];
            data[j] = value;
            inv_count += i - j;
        }
        if (into_buf)  std::copy(data, data + n, buf);
        return (inv_count);
    }

    const std::size_t   half { n / 2 };

    inv_count += _inv_merge_sort_(data, buf, half, comp, ! into_buf);
    inv_count +=
        _inv_merge_sort_(data + half, buf + half, n - half, comp, ! into_buf);

    const E *from { into_buf ? data : buf };
    E       *to { into_buf ? buf : data };

    if (! comp(from[half], from[half - 1]))  // Already in order
        std::copy(from, from + n, to);
    else
        inv_count += _inv_merge_both_ends_(from, n, to, comp);
    return (inv_count);
}

// ----------------------------------------------------------------------------

// Sorts data[0, n) in place with whichever of the above suits the type
//
template<typename E, typename Comp>
static inline std::size_t
_inv_sort_(E *data, E *buf, std::size_t n, Comp &comp)  {

    if constexpr (std::is_arithmetic_v<E> || std::is_enum_v<E>)
        return (_inv_merge_sort_(data, buf, n, comp, false));
    else
        return (_inv_half_buffer_sort_(data, buf, n, comp));
}

// ----------------------------------------------------------------------------

// Returns how many of the first diag elements of the merge of a and b come
// from a
//
template<typename E, typename Comp>
static std::size_t
_inv_co_rank_(const E *a,
              std::size_t na,
              const E *b,
              std::size_t nb,
              std::size_t diag,
              Comp &comp)  {

    std::size_t low { diag > nb ? diag - nb : 0 };
    std::size_t high { std::min(diag, na) };

    while (low < high)  {
        const std::size_t   mid { low + (high - low) / 2 };

        if (comp(b[diag - mid - 1], a[mid]))
            high = mid;
        else
            low = mid + 1;
    }
    return (low);
}

// ----------------------------------------------------------------------------

// Parallel version of the above. chunks must be a power of 2 and <= n. The
// chunks are sorted concurrently and then merged pair by pair, each merge
// being cut into independent segments. Only the calling thread waits.
//
template<typename E, typename Comp>
static std::size_t
_inv_parallel_sort_(E *data,
                    E *buf,
                    std::size_t n,
                    Comp &comp,
                    std::size_t chunks,
                    ThreadPool &pool)  {

    std::vector<std::future<std::size_t>>   futures;
    std::size_t                             inv_count { 0 };
    const auto                              bound =
        [n, chunks](std::size_t i) -> std::size_t  { return (i * n / chunks); };

    // All tasks must finish before an exception may unwind the buffers
    //
    const auto  drain =
        [&futures, &inv_count]() -> void  {
            for (auto &fut : futures)  fut.wait();
            for (auto &fut : futures)  inv_count += fut.get();
            futures.clear();
        };

    futures.reserve(chunks);
    for (std::size_t c { 0 }; c < chunks; ++c)  {
        futures.push_back(pool.dispatch(
            false,
            [data, buf, comp, lo = bound(c), hi = bound(c + 1)]()
                mutable -> std::size_t  {
                return (_inv_sort_(data + lo, buf + lo, hi - lo, comp));
            }));
    }
    drain();

    E   *from { data };
    E   *to { buf };

    for (std::size_t width { 1 }; width < chunks; width *= 2)  {
        const std::size_t   segments { 2 * width };  // Per pair of runs
        const bool          last { segments == chunks };

        for (std::size_t c { 0 }; c < chunks; c += 2 * width)  {
            const std::size_t   lo { bound(c) };
            const std::size_t   na { bound(c + width) - lo };
            const std::size_t   nb { bound(c + 2 * width) - lo - na };
            const E             *a { from + lo };
            const E             *b { a + na };
            std::size_t         diag { 0 };
            std::size_t         ia { 0 };

            for (std::size_t s { 1 }; s <= segments; ++s)  {
                const std::size_t   next_diag { s * (na + nb) / segments };
                const std::size_t   next_ia {
                    _inv_co_rank_(a, na, b, nb, next_diag, comp)
                };

                futures.push_back(pool.dispatch(
                    false,
                    [a, b, na, comp, last, out = to + lo + diag,
                     i = ia, i_end = next_ia,
                     j = diag - ia, j_end = next_diag - next_ia]()
                        mutable -> std::size_t  {
                        // The last merge does not need to write its result
                        //
                        return (last
                            ? _inv_merge_<false>(a + i, a + i_end,
                                                 b + j, b + j_end,
                                                 a + na, out, comp)
                            : _inv_merge_<true>(a + i, a + i_end,
                                                b + j, b + j_end,
                                                a + na, out, comp));
                    }));
                diag = next_diag;
                ia = next_ia;
            }
        }
        drain();
        std::swap(from, to);
    }
    return (inv_count);
}

// ----------------------------------------------------------------------------

// Counts the inversions in data[0, n), reordering it in the process
//
template<typename E, typename Comp>
static std::size_t
_count_inversions_(E *data,
                   std::size_t n,
                   Comp &comp,
                   long thread_level,
                   ThreadPool &pool)  {

    const auto  buf { std::make_unique_for_overwrite<E[]>(n) };

    if (thread_level > 2 && n >= ThreadPool::MUL_THR_THHOLD)  {
        const std::size_t   chunks {
            std::bit_floor(std::min(std::size_t(thread_level), n))
        };

        return (_inv_parallel_sort_(data, buf.get(), n, comp, chunks, pool));
    }
    if (n <= 16)
        return (_inv_sort_(data, buf.get(), n, comp));

    const std::size_t   half { n / 2 };
    std::size_t         inv_count {
        _inv_sort_(data, buf.get(), half, comp)
    };

    inv_count += _inv_sort_(data + half, buf.get() + half, n - half, comp);
    inv_count += _inv_merge_<false>(data, data + half, data + half, data + n,
                                    data + half, buf.get(), comp);
    return (inv_count);
}

// ----------------------------------------------------------------------------

struct _LikeClauseUtil_  {

    using value_type = unsigned char;

    // This lookup table is used to help decode the first byte of
    // a multibyte UTF8 character.
    //
    inline static const value_type  CHAR_TRANS1[] = {
        0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b,
        0x0c, 0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17,
        0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x00, 0x01, 0x02, 0x03,
        0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f,
        0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x00, 0x01, 0x02, 0x03,
        0x00, 0x01, 0x00, 0x00,
    };

    inline static const value_type  UPPER_TO_LOWER[] = {
        0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19,
        20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37,
        38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55,
        56, 57, 58, 59, 60, 61, 62, 63, 64, 97, 98, 99, 100, 101, 102, 103,
        104, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114, 115, 116, 117,
        118, 119, 120, 121, 122, 91, 92, 93, 94, 95, 96, 97, 98, 99, 100, 101,
        102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114, 115,
        116, 117, 118, 119, 120, 121, 122, 123, 124, 125, 126, 127, 128, 129,
        130, 131, 132, 133, 134, 135, 136, 137, 138, 139, 140, 141, 142, 143,
        144, 145, 146, 147, 148, 149, 150, 151, 152, 153, 154, 155, 156, 157,
        158, 159, 160, 161, 162, 163, 164, 165, 166, 167, 168, 169, 170, 171,
        172, 173, 174, 175, 176, 177, 178, 179, 180, 181, 182, 183, 184, 185,
        186, 187, 188, 189, 190, 191, 192, 193, 194, 195, 196, 197, 198, 199,
        200, 201, 202, 203, 204, 205, 206, 207, 208, 209, 210, 211, 212, 213,
        214, 215, 216, 217, 218, 219, 220, 221, 222, 223, 224, 225, 226, 227,
        228, 229, 230, 231, 232, 233, 234, 235, 236, 237, 238, 239, 240, 241,
        242, 243, 244, 245, 246, 247, 248, 249, 250, 251, 252, 253, 254, 255,
    };

    static unsigned int char_read(const value_type **str_ptr_ptr)  {

        unsigned int    c { *((*str_ptr_ptr)++) };

        // For this routine, we assume the char string is always
        // zero-terminated.
        //
        if (c >= 0xc0)  {
            c = CHAR_TRANS1[c - 0xc0];
            while ((*(*str_ptr_ptr) & 0xc0) == 0x80)
                c = (c << 6) + (0x3f & *((*str_ptr_ptr)++));
            if (c < 0x80 ||
                (c & 0xFFFFF800) == 0xD800 || (c & 0xFFFFFFFE) == 0xFFFE)
                c = 0xFFFD;
        }

        return (c);
    }

    static inline void upper_to_lower(unsigned int &val)  {

        if (! (val & ~0x7f))
            val = UPPER_TO_LOWER[val];
    }
};

// ----------------------------------------------------------------------------

// NO_WILDCARD_MATCH means that there is no match, and that the input was
// exhausted while the rest of the pattern was still looking for something
// after a '*'. So, no later starting position of that '*' can match
// either, and the caller's '*' should stop retrying. Without this, a
// pattern with several '*' takes exponential time on an input that does
// not match.
//
enum class  like_clause_res : unsigned char  {

    NO_MATCH = 0,
    MATCH = 1,
    NO_MATCH_INPUT_EXHAUSTED = 2,
};

// This compares two null-terminated strings for equality where the first
// string can potentially be a "glob" expression (forget about regular
// expressions).
// It returns true if they are matched-equal and false if they are not
// matched-equal.
//
// Globbing rules:
//
//      '*'       Matches any sequence of zero or more characters.
//
//      '?'       Matches exactly one character.
//
//     [...]      Matches one character from the enclosed list of
//                characters.
//
//     [^...]     Matches one character not in the enclosed list.
//
// With the [...] and [^...] matching, a ']' character can be included
// in the list by making it the first character after '[' or '^'.  A
// range of characters can be specified using '-'.  Example:
// "[a-z]" matches any single lower-case letter. To match a '-', make
// it the last character in the list.
//
// Hints: to match '*' or '?', put them in "[]". Like this:
//        abc[*]xyz matches "abc*xyz" only
//
// NOTE: This could be, in some cases, n-squared. But it is pretty fast with
//       moderately sized strings. I have not tested this with huge/massive
//       strings.
//
static inline like_clause_res
_like_clause_compare_impl_(const char *pattern,
                           const char *input_str,
                           bool case_insensitive,
                           unsigned int esc_char)  {

    using value_type = _LikeClauseUtil_::value_type;

    const value_type    *upattern {
        reinterpret_cast<const value_type *>(pattern)
    };
    const value_type    *uinput_str {
        reinterpret_cast<const value_type *>(input_str)
    };
    unsigned int        c, c2;
    const value_type    match_one { '?' };
    const value_type    match_all { '*' };
    const value_type    match_set { '[' };
    // True if the previous character was escape
    //
    bool                prev_escape { false };

    while ((c = _LikeClauseUtil_::char_read(&upattern)) != 0)  {
        if (c == match_all && ! prev_escape)  {
            while ((c = _LikeClauseUtil_::char_read(&upattern)) == match_all ||
                   c == match_one)  {
                if (c == match_one &&
                    _LikeClauseUtil_::char_read(&uinput_str) == 0)
                    return (like_clause_res::NO_MATCH_INPUT_EXHAUSTED);
            }
            if (c == 0)  {
                return (like_clause_res::MATCH);
            }
            else if (c == esc_char)  {
                c = _LikeClauseUtil_::char_read(&upattern);
                if (c == 0)
                    return (like_clause_res::NO_MATCH);
            }
            else if (c == match_set)  {
                like_clause_res rc { like_clause_res::NO_MATCH };

                while (*uinput_str &&
                       (rc = _like_clause_compare_impl_(
                           reinterpret_cast<const char *>(&upattern[-1]),
                           reinterpret_cast<const char *>(uinput_str),
                           case_insensitive,
                           esc_char)) == like_clause_res::NO_MATCH)  {
                    if ((*(uinput_str++)) >= 0xc0)
                        while ((*uinput_str & 0xc0) == 0x80)
                            uinput_str++;
                }
                return (*uinput_str != 0
                            ? rc : like_clause_res::NO_MATCH_INPUT_EXHAUSTED);
            }
            while ((c2 = _LikeClauseUtil_::char_read(&uinput_str)) != 0)  {
                if (case_insensitive)  {
                    _LikeClauseUtil_::upper_to_lower(c2);
                    _LikeClauseUtil_::upper_to_lower(c);
                    while (c2 != 0 && c2 != c)  {
                        c2 = _LikeClauseUtil_::char_read(&uinput_str);
                        _LikeClauseUtil_::upper_to_lower(c2);
                    }
                }
                else  {
                    while (c2 != 0 && c2 != c)
                        c2 = _LikeClauseUtil_::char_read(&uinput_str);
                }
                if (c2 == 0)
                    return (like_clause_res::NO_MATCH_INPUT_EXHAUSTED);

                const like_clause_res   rc {
                    _like_clause_compare_impl_(
                        reinterpret_cast<const char *>(upattern),
                        reinterpret_cast<const char *>(uinput_str),
                        case_insensitive,
                        esc_char)
                };

                // A match, or a failure caused by running out of input.
                // In both cases retrying with this '*' consuming more is
                // pointless.
                //
                if (rc != like_clause_res::NO_MATCH)
                    return (rc);
            }
            return (like_clause_res::NO_MATCH_INPUT_EXHAUSTED);
        }
        else if (c == match_one && ! prev_escape)  {
            if (_LikeClauseUtil_::char_read(&uinput_str) == 0)
                return (like_clause_res::NO_MATCH_INPUT_EXHAUSTED);
        }
        else if (c == match_set && ! prev_escape)  {
            unsigned int    prior_c { 0 };
            int             seen { 0 };
            int             invert { 0 };

            c = _LikeClauseUtil_::char_read(&uinput_str);
            if (c == 0)
                return (like_clause_res::NO_MATCH_INPUT_EXHAUSTED);
            c2 = _LikeClauseUtil_::char_read(&upattern);
            if (c2 == '^')  {
                invert = 1;
                c2 = _LikeClauseUtil_::char_read(&upattern);
            }
            if (c2 == ']')  {
                if (c == ']')
                    seen = 1;
                c2 = _LikeClauseUtil_::char_read(&upattern);
            }
            while (c2 && c2 != ']')  {
                if (c2 == '-' &&
                    upattern[0] != ']' &&
                    upattern[0] != 0 &&
                    prior_c > 0)  {
                    c2 = _LikeClauseUtil_::char_read(&upattern);
                    if (c >= prior_c && c <= c2)
                        seen = 1;
                    prior_c = 0;
                }
                else  {
                    if (c == c2)
                        seen = 1;
                    prior_c = c2;
                }
                c2 = _LikeClauseUtil_::char_read(&upattern);
            }
            if (c2 == 0 || (seen ^ invert) == 0)
                return (like_clause_res::NO_MATCH);
        }
        else if (esc_char == c && ! prev_escape)  {
            prev_escape = true;
        }
        else  {
            c2 = _LikeClauseUtil_::char_read(&uinput_str);
            if (c2 == 0)
                return (like_clause_res::NO_MATCH_INPUT_EXHAUSTED);
            if (case_insensitive)  {
                _LikeClauseUtil_::upper_to_lower(c);
                _LikeClauseUtil_::upper_to_lower(c2);
            }
            if (c != c2)
                return (like_clause_res::NO_MATCH);
            prev_escape = false;
        }
    }

    return (*uinput_str == 0
                ? like_clause_res::MATCH : like_clause_res::NO_MATCH);
}

// ----------------------------------------------------------------------------

static inline bool
_like_clause_compare_(const char *pattern,
                      const char *input_str,
                      bool case_insensitive = false,
                      unsigned int esc_char = '\\')  {

    return (_like_clause_compare_impl_(pattern,
                                       input_str,
                                       case_insensitive,
                                       esc_char) == like_clause_res::MATCH);
}

// ----------------------------------------------------------------------------

template<typename V, typename N>
static inline std::pair<N, N>
_get_inclusive_indices_(const V &vec, N begin, N end, inclusiveness incld)  {

    const N col_s { N(vec.size()) };
    N       col_begin { begin < col_s ? begin : col_s };
    N       col_end { col_begin < end ? end : col_begin };

    if (col_end > col_s)  col_end = col_s;
    if (incld == inclusiveness::end)  {
        if (col_begin < col_s)  col_begin += 1;
        if (col_end < col_s)  col_end += 1;
    }
    else if (incld == inclusiveness::both)  {
        if (col_end < col_s)  col_end += 1;
    }
    else if (incld == inclusiveness::neither)  {
        if (col_begin < col_s)  col_begin += 1;
    }

    return (std::pair<N, N>{ col_begin, col_end });
}

// ----------------------------------------------------------------------------

//
// KShape stuff
//

// ----------------------------------------------------------------------------

// Radix-2 FFT on separate real and imaginary arrays. forward() takes natural
// order and leaves the spectrum in bit-reversed order, inverse() takes
// bit-reversed order back to natural order (unscaled). Since spectra are only
// multiplied element-wise in between, no reordering is ever needed.
//
template<typename T>
struct  _KShapeFFT_  {

    long            len;  // Power of 2 >= 2 * series length - 1
    std::vector<T>  cos_ { };
    std::vector<T>  sin_ { };  // Stage with half size h starts at h - 1

    explicit
    _KShapeFFT_(long series_len)
        : len(long(std::bit_ceil(
              std::size_t(std::max(2 * series_len - 1, 1L))))),
          cos_(len),
          sin_(len)  {

        for (long h { 1 }; h < len; h *= 2)
            for (long j { 0 }; j < h; ++j)  {
                const double    angle { M_PI * double(j) / double(h) };

                cos_[h - 1 + j] = T(std::cos(angle));
                sin_[h - 1 + j] = T(std::sin(angle));
            }
    }

    void forward(T *re, T *im) const  {

        for (long h { len / 2 }; h >= 1; h /= 2)  {
            const T *c { cos_.data() + h - 1 };
            const T *s { sin_.data() + h - 1 };

            for (long k { 0 }; k < len; k += 2 * h)  {
                T   *lr { re + k }, *li { im + k };
                T   *hr { lr + h }, *hi { li + h };

                for (long j { 0 }; j < h; ++j)  {
                    const T dr { lr[j] - hr[j] };
                    const T di { li[j] - hi[j] };

                    lr[j] += hr[j];
                    li[j] += hi[j];
                    hr[j] = dr * c[j] + di * s[j];
                    hi[j] = di * c[j] - dr * s[j];
                }
            }
        }
    }

    void inverse(T *re, T *im) const  {

        for (long h { 1 }; h < len; h *= 2)  {
            const T *c { cos_.data() + h - 1 };
            const T *s { sin_.data() + h - 1 };

            for (long k { 0 }; k < len; k += 2 * h)  {
                T   *lr { re + k }, *li { im + k };
                T   *hr { lr + h }, *hi { li + h };

                for (long j { 0 }; j < h; ++j)  {
                    const T tr { hr[j] * c[j] - hi[j] * s[j] };
                    const T ti { hr[j] * s[j] + hi[j] * c[j] };

                    hr[j] = lr[j] - tr;
                    hi[j] = li[j] - ti;
                    lr[j] += tr;
                    li[j] += ti;
                }
            }
        }
    }
};

// ----------------------------------------------------------------------------

// Cross-correlates one series (spectrum xr/xi) with two centroids at once.
// The centroids are packed as C1 + i * C2 (qr/qi), so the real part of the
// inverse transform belongs to C1 and the imaginary part to C2. The cross
// spectra of all dimensions are summed before the single inverse transform.
//
template<typename T>
inline void
_kshape_cross_corr_(const _KShapeFFT_<T> &fft,
                    long n_dims,
                    const T *xr, const T *xi,
                    const T *qr, const T *qi,
                    T *wr, T *wi)  {

    const long  len { fft.len };

    std::fill(wr, wr + len, T(0));
    std::fill(wi, wi + len, T(0));
    for (long d { 0 }; d < n_dims; ++d)  {
        const long  off { d * len };

        for (long i { 0 }; i < len; ++i)  {
            const T a { xr[off + i] }, b { xi[off + i] };
            const T c { qr[off + i] }, e { qi[off + i] };

            wr[i] += c * a + e * b;  // Q * conj(X)
            wi[i] += e * a - c * b;
        }
    }
    fft.inverse(wr, wi);
}

// ----------------------------------------------------------------------------

// Largest correlation and its lag, for lags -(m - 1) to m - 1
//
template<typename T>
inline std::pair<T, long>
_kshape_peak_(const T *cc, long m, long len)  {

    T       best { std::numeric_limits<T>::lowest() };
    long    lag { 0 };

    for (long s { 1 - m }; s < 0; ++s)
        if (cc[len + s] > best)  { best = cc[len + s]; lag = s; }
    for (long s { 0 }; s < m; ++s)
        if (cc[s] > best)  { best = cc[s]; lag = s; }
    return { best, lag };
}

// ----------------------------------------------------------------------------

// k-Shape centroid extraction for one dimension. rows are the members' series
// and shifts their alignments. The centroid is the dominant eigenvector of
// Q' X' X Q, where X holds the aligned members and Q centers (only when
// center is true). It is found by power iteration, starting from the mean of
// the aligned members, so X' X is never formed.
//
template<typename T>
inline void
_kshape_extract_shape_(const std::vector<const T *> &rows,
                       const std::vector<long> &shifts,
                       long m,
                       bool center,
                       T *centroid,
                       std::vector<T> &work)  {

    constexpr long  MAX_POWER_ITER { 1000 };
    constexpr T     EPS { std::numeric_limits<T>::epsilon() };
    constexpr T     TOL { std::max(T(1e-12), T(4096) * EPS * EPS) };

    // Centers (optionally) and scales to unit length. Returns the old length
    //
    auto        unit = [m, center](T *v) -> T  {
        if (center)  {
            const T mean { std::accumulate(v, v + m, T(0)) / T(m) };

            for (long i { 0 }; i < m; ++i)  v[i] -= mean;
        }

        T   ss { 0 };

        for (long i { 0 }; i < m; ++i)  ss += v[i] * v[i];

        const T len { std::sqrt(ss) };

        if (len > T(0))
            for (long i { 0 }; i < m; ++i)  v[i] /= len;
        return (len);
    };
    const long  n_rows { long(rows.size()) };

    std::fill(centroid, centroid + m, T(0));
    for (long r { 0 }; r < n_rows; ++r)  {
        const long  s { shifts[r] };
        const long  end { std::min(m, m + s) };

        for (long i { std::max(0L, s) }; i < end; ++i)
            centroid[i] += rows[r][i - s];
    }
    if (! (unit(centroid) > T(0)))  {  // Members cancel each other out
        const long  s { shifts[0] };
        const long  end { std::min(m, m + s) };

        std::fill(centroid, centroid + m, T(0));
        for (long i { std::max(0L, s) }; i < end; ++i)
            centroid[i] = rows[0][i - s];
        if (! (unit(centroid) > T(0)))  return;
    }

    T   eigen_val { 0 };

    work.resize(m);
    for (long iter { 0 }; iter < MAX_POWER_ITER; ++iter)  {
        std::fill(work.begin(), work.end(), T(0));
        for (long r { 0 }; r < n_rows; ++r)  {
            const long  s { shifts[r] };
            const long  beg { std::max(0L, s) };
            const long  end { std::min(m, m + s) };
            const T     *row { rows[r] };
            T           dot { 0 };

            for (long i { beg }; i < end; ++i)  dot += row[i - s] * centroid[i];
            for (long i { beg }; i < end; ++i)  work[i] += dot * row[i - s];
        }
        eigen_val = unit(work.data());
        if (! (eigen_val > T(0)))  break;

        T   diff { 0 };

        for (long i { 0 }; i < m; ++i)  {
            const T d { work[i] - centroid[i] };

            diff += d * d;
            centroid[i] = work[i];
        }
        if (diff <= TOL)  break;
    }

    // Without centering, dimensions keep their relative magnitudes
    //
    if (! center)  {
        const T scale { std::sqrt(eigen_val / T(n_rows)) };

        for (long i { 0 }; i < m; ++i)  centroid[i] *= scale;
    }
}

// ----------------------------------------------------------------------------

//
// Markov Chain stationary distribution stuff
//

// ----------------------------------------------------------------------------

template<typename T>
[[nodiscard]] inline std::size_t _num_dims_(const T &val) noexcept  {

    static constexpr bool   is_md { random_acc_cont<T> };

    if constexpr (is_md)  return (val.size());
    else  return (std::size_t(1));
}

// ----------------------------------------------------------------------------

template<typename T>
[[nodiscard]] inline auto _elem_(const T &val, std::size_t d) noexcept  {

    static constexpr bool   is_md { random_acc_cont<T> };

    if constexpr (is_md)  return (val[d]);
    else  return (val);  // scalar: the value itself, d ignored
}

// ----------------------------------------------------------------------------

// Compute per-dimension min/max from a sequence of N-D points.
//
template<typename T, typename A>
void _compute_bounds_(const std::vector<T, A> &column,
                      std::vector<scalar_t<T>> &out_min,
                      std::vector<scalar_t<T>> &out_max)  {

    static constexpr bool   is_md { random_acc_cont<T> };
    const std::size_t       ndim { _num_dims_(column[0]) };

    if (out_min.empty())  out_min.resize(ndim);
    if (out_max.empty())  out_max.resize(ndim);

    out_min.assign(ndim, _elem_(column[0], 0));
    out_max.assign(ndim, _elem_(column[0], 0));
    if constexpr (is_md)  {
        for (const auto &pt : column)
            for (std::size_t d { 0 }; d < ndim; ++d)  {
                if (pt[d] < out_min[d])  out_min[d] = pt[d];
                if (pt[d] > out_max[d])  out_max[d] = pt[d];
            }
    }
    else  {
        for (const auto &v : column)  {
            if (v < out_min[0])  out_min[0] = v;
            if (v > out_max[0])  out_max[0] = v;
        }
    }

    // Nudge max outward so the top value lands inside the last bin,
    // not on the right edge.
    //
    using data_t = scalar_t<T>;

    for (std::size_t d { 0 }; d < ndim; ++d)
        out_max[d] += std::numeric_limits<data_t>::epsilon() *
                      std::abs(out_max[d]) * data_t(100);
}

// ----------------------------------------------------------------------------

// Maps one scalar value to a bin index in [0, bins-1].
//
template<typename S>
[[nodiscard]] inline std::size_t
_discretize_single_dim_(S val, S lo, S hi, std::size_t bins) noexcept  {

    const S range { hi - lo };

    return (static_cast<std::size_t>(
        std::min<S>(S(bins - 1),
                    std::max<S>(S(0),
                                std::floor((val - lo) / range * S(bins))))));
}

// ----------------------------------------------------------------------------

// Maps a full T observation to a single flat state index using
// row-major (C-order) flattening across all dimensions.
//
// Scalar:  flat = bin(dim0)                    (bins^1 states)
// MD:      flat = bin(d0)*bins^(N-1) + ...     (bins^N states)
//
template<typename T>
[[nodiscard]] std::size_t
_discretize_joint_(const T &pt,
                   const std::vector<scalar_t<T>> &lo,
                   const std::vector<scalar_t<T>> &hi,
                   std::size_t bins) noexcept  {

    static constexpr bool   is_md { random_acc_cont<T> };

    const std::size_t   ndim { _num_dims_(pt) };
    std::size_t         flat { 0 };

    if constexpr (is_md)  {
        for (std::size_t d { 0 }; d < ndim; ++d)
            flat = flat * bins +
                   _discretize_single_dim_(pt[d], lo[d], hi[d], bins);
    }
    else  {
        flat = _discretize_single_dim_(pt, lo[0], hi[0], bins);
    }
    return (flat);
}

// ----------------------------------------------------------------------------

// Accumulates raw transition counts into a flat
// (num_states × num_states) row-major count matrix.
//
// For option A: call with full joint discretization.
// For option C: call once per dimension with 1-D projection.
//
template<typename T, typename A>
[[nodiscard]] std::vector<std::size_t>
_count_transitions_(const std::vector<T, A> &column,
                    const std::vector<scalar_t<T>> &lo,
                    const std::vector<scalar_t<T>> &hi,
                    std::size_t bins,
                    std::size_t num_states)  {

    std::vector<std::size_t>    counts(num_states * num_states, 0);

    for (std::size_t i { 0 }; (i + 1) < column.size(); ++i)  {
        const std::size_t   from {
            _discretize_joint_<T>(column[i], lo, hi, bins)
        };
        const std::size_t   to {
            _discretize_joint_<T>(column[i + 1], lo, hi, bins)
        };

        counts[from * num_states + to] += 1;
    }
    return (counts);
}

// ----------------------------------------------------------------------------

// Converts raw counts -> row-stochastic probability matrix.
// Rows with zero total get a uniform distribution so the
// matrix stays ergodic for power iteration.
//
template<typename S>
[[nodiscard]] std::vector<S>
_normalize_rows_(const std::vector<std::size_t> &counts,
                 std::size_t num_states)  {

    std::vector<S>  prob(num_states * num_states, S(0));

    for (std::size_t r { 0 }; r < num_states; ++r)  {
        std::size_t row_sum { 0 };

        for (std::size_t c { 0 }; c < num_states; ++c)
            row_sum += counts[r * num_states + c];

        // Laplace smoothing: add 1 to every count.
        // Visited rows: data dominates, smoothing is negligible.
        // Unvisited rows: small uniform prior instead of hard uniform,
        // keeping the matrix ergodic without swamping real signal.
        //
        const S inv { S(1) / S(row_sum + num_states) };

        for (std::size_t c { 0 }; c < num_states; ++c)
            prob[r * num_states + c] = S(counts[r * num_states + c] + 1) * inv;
    }
    return (prob);
}

// ----------------------------------------------------------------------------

//   T = double                -> 1-D, bins states
//   T = std::vector<double>   -> N-D, bins^N states (runtime N)
//   T = std::array<double, N> -> N-D, bins^N states (compile N)
//
// Discretizes column into a joint state space, counts transitions,
// normalizes, and loads num_states columns named
//   col_prefix + "0" .. col_prefix + "<num_states-1>"
// into df.
//
// Returns the column names, ready to pass to MC_station_dist().
//
template<typename V>
[[nodiscard]]
std::vector<scalar_t<typename V::value_type>>
_build_transition_column_(const V &column, std::size_t bins)  {

    using T = typename V::value_type;
    using A = typename V::allocator_type;
    using S = scalar_t<T>;

#ifdef HMDF_SANITY_EXCEPTIONS
    if (column.size() < 2)
        throw DataFrameError(
            "_build_transition_column_(): column must have >= 2 points");
#endif // HMDF_SANITY_EXCEPTIONS

    // Compute state space size (bins^N).  Cap to avoid accidental explosion.
    //
    const std::size_t   ndim { _num_dims_(column[0]) };
    std::size_t         num_states { 1 };

    for (std::size_t d { 0 }; d < ndim; ++d)  {
        if (num_states > (std::size_t(10000) / bins))
            throw DataFrameError(
                "_build_transition_column_(): state space too large; "
                "reduce bins or number of dimensions");
        num_states *= bins;
    }

    // 1. Bounds
    //
    std::vector<S>  low, high;

    _compute_bounds_<T>(column, low, high);

    // 2. Count transitions
    //
    const auto  counts {
        _count_transitions_<T, A>(column, low, high, bins, num_states)
    };

    // 3. Normalize
    //
    const auto  prob { _normalize_rows_<S>(counts, num_states) };

    return (prob);
}

} // namespace hmdf

// ----------------------------------------------------------------------------

// Local Variables:
// mode:C++
// tab-width:4
// c-basic-offset:4
// End:
