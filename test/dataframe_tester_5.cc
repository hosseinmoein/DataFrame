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

#include <DataFrame/DataFrame.h>
#include <DataFrame/DataFrameFinancialVisitors.h>
#include <DataFrame/DataFrameMLVisitors.h>
#include <DataFrame/DataFrameStatsVisitors.h>
#include <DataFrame/DataFrameTransformVisitors.h>
#include <DataFrame/RandGen.h>

#include <array>
#include <cassert>
#include <cmath>
#include <cstdio>
#include <filesystem>
#include <iostream>
#include <random>
#include <ranges>
#include <stdexcept>
#include <string>

using namespace hmdf;

// A DataFrame with ulong index type
//
using ULDataFrame = StdDataFrame<unsigned long>;
using StrDataFrame = StdDataFrame<std::string>;
using DTDataFrame = StdDataFrame256<DateTime>;
using StrDataFrame2 = StdDataFrame256<std::string>;

template<typename T>
using StlVecType = typename ULDataFrame::template StlVecType<T>;

// ----------------------------------------------------------------------------

static void test_permutation_vec()  {

    std::cout << "\nTesting permutation_vec( ) ..." << std::endl;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    const auto  res1 =
        df.permutation_vec<double>("IBM_Close", sort_spec::ascen);
    const auto  &close = df.get_column<double>("IBM_Close");

    assert(close.size() == res1.size());
    for (std::size_t i { 1 }; i < close.size(); ++i)
        assert(close[res1[i - 1]] <= close[res1[i]]);

    const auto  res2 =
        df.permutation_vec<double>("IBM_Close", sort_spec::desce);

    assert(close.size() == res2.size());
    for (std::size_t i { 1 }; i < close.size(); ++i)
        assert(close[res2[i - 1]] >= close[res2[i]]);

    const auto  res3 =
        df.permutation_vec<double, long>("IBM_Close", sort_spec::ascen,
                                         "IBM_Volume", sort_spec::desce);
    const auto  &volume = df.get_column<long>("IBM_Volume");

    assert(res3.size() == std::min(close.size(), volume.size()));
    for (std::size_t i { 1 }; i < std::min(close.size(), volume.size()); ++i) {
        if (close[res3[i - 1]] == close[res3[i]])
            assert(volume[res3[i - 1]] >= volume[res3[i]]);
        else
            assert(close[res3[i - 1]] <= close[res3[i]]);
    }

    const auto  res4 =
        df.permutation_vec<double, long, double>(
            "IBM_Close", sort_spec::ascen,
            "IBM_Volume", sort_spec::desce,
            "IBM_Open", sort_spec::desce);
    const auto  &open = df.get_column<double>("IBM_Open");
    const auto  min_size =
        std::min({ close.size(), volume.size(), open.size() });

    assert(res4.size() == min_size);
    for (std::size_t i { 1 }; i < min_size; ++i) {
        if (close[res4[i - 1]] == close[res4[i]])  {
            if (volume[res4[i - 1]] == volume[res4[i]])
                assert(open[res4[i - 1]] >= open[res4[i]]);
            else
                assert(volume[res4[i - 1]] >= volume[res4[i]]);
        }
        else
            assert(close[res4[i - 1]] <= close[res4[i]]);
    }
}

// ----------------------------------------------------------------------------

static void test_get_data_every_n()  {

    std::cout << "\nTesting get_data_every_n( ) ..." << std::endl;

    ULDataFrame                df;
    StlVecType<unsigned long>  idxvec =
        { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18,
          19, 20, 21 };
    StlVecType<double>         dblvec =
        { 0, 15, -14, 2, 1, 12, 11, 8, 7, 6, 5, 9, 10, 1, 2, 3, 4, 5 };
    StlVecType<double>         dblvec2 =
        { 100, 101, 102, 103, 104, 105, 106.55, 107.34, 1.8, 111, 112, 113,
          114, 115, 116, 50, 51, 52, 53, 54, 55 };
    StlVecType<int>            intvec = { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 };
    StlVecType<std::string>    strvec =
        { "zz", "bb", "ww", "ee", "ff", "gg", "hh", "ii", "jj", "kk",
          "ll", "oo" };

    df.load_data(std::move(idxvec),
                 std::make_pair("dbl_col", dblvec),
                 std::make_pair("dbl_col_2", dblvec2));
    df.load_column("int_col", std::move(intvec),
                   nan_policy::dont_pad_with_nans);
    df.load_column("str_col", std::move(strvec),
                   nan_policy::dont_pad_with_nans);

    auto    df2 = df.get_data_every_n<double, std::string, int>(3, 1);

    assert(df2.get_index().size() == 7);
    assert(df2.get_index()[0] == 2);
    assert(df2.get_index()[3] == 11);
    assert(df2.get_index()[6] == 20);

    assert(df2.get_column<double>("dbl_col").size() == 7);
    assert(df2.get_column<double>("dbl_col")[0] == 15.0);
    assert(df2.get_column<double>("dbl_col")[3] == 5.0);
    assert(std::isnan(df2.get_column<double>("dbl_col")[6]));

    assert(df2.get_column<double>("dbl_col_2").size() == 7);
    assert(df2.get_column<double>("dbl_col_2")[0] == 101.0);
    assert(df2.get_column<double>("dbl_col_2")[3] == 112.0);
    assert(df2.get_column<double>("dbl_col_2")[6] == 54.0);

    assert(df2.get_column<int>("int_col").size() == 3);
    assert(df2.get_column<int>("int_col")[0] == 2);
    assert(df2.get_column<int>("int_col")[1] == 5);
    assert(df2.get_column<int>("int_col")[2] == 8);

    assert(df2.get_column<std::string>("str_col").size() == 4);
    assert(df2.get_column<std::string>("str_col")[0] == "bb");
    assert(df2.get_column<std::string>("str_col")[1] == "ff");
    assert(df2.get_column<std::string>("str_col")[3] == "ll");

    const auto  view = df.get_view_every_n<double, std::string, int>(3, 1);

    assert(view.get_index().size() == 7);
    assert(view.get_index()[0] == 2);
    assert(view.get_index()[3] == 11);
    assert(view.get_index()[6] == 20);

    assert(view.get_column<double>("dbl_col").size() == 7);
    assert(view.get_column<double>("dbl_col")[0] == 15.0);
    assert(view.get_column<double>("dbl_col")[3] == 5.0);
    assert(std::isnan(view.get_column<double>("dbl_col")[6]));

    assert(view.get_column<double>("dbl_col_2").size() == 7);
    assert(view.get_column<double>("dbl_col_2")[0] == 101.0);
    assert(view.get_column<double>("dbl_col_2")[3] == 112.0);
    assert(view.get_column<double>("dbl_col_2")[6] == 54.0);

    assert(view.get_column<int>("int_col").size() == 3);
    assert(view.get_column<int>("int_col")[0] == 2);
    assert(view.get_column<int>("int_col")[1] == 5);
    assert(view.get_column<int>("int_col")[2] == 8);

    assert(view.get_column<std::string>("str_col").size() == 4);
    assert(view.get_column<std::string>("str_col")[0] == "bb");
    assert(view.get_column<std::string>("str_col")[1] == "ff");
    assert(view.get_column<std::string>("str_col")[3] == "ll");
}

// ----------------------------------------------------------------------------

static void test_get_n_largest_data()  {

    std::cout << "\nTesting get_n_largest_data( ) ..." << std::endl;

    typedef StdDataFrame64<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    auto        res_df =
        df.get_n_largest_data<double, double, long>("IBM_Close", 5);
    const auto  res_vw =
        df.get_n_largest_view<double, double, long>("IBM_Close", 5);

    assert(res_df.get_index().size() == 5);
    assert(res_vw.get_index().size() == 5);
    assert((res_df.get_index()[0] == "2013-03-14"));
    assert((res_vw.get_index()[0] == "2013-03-14"));
    assert((res_df.get_index()[3] == "2013-04-02"));
    assert((res_vw.get_index()[3] == "2013-04-02"));
    assert(res_df.get_column<double>("IBM_Low").size() == 5);
    assert(res_vw.get_column<double>("IBM_Low").size() == 5);
    assert(res_df.get_column<double>("IBM_Close").size() == 5);
    assert(res_vw.get_column<double>("IBM_Close").size() == 5);
    assert((
        std::fabs(res_df.get_column<double>("IBM_Close")[1] - 215.06) < 0.01));
    assert((
        std::fabs(res_vw.get_column<double>("IBM_Close")[1] - 215.06) < 0.01));
    assert((
        std::fabs(res_df.get_column<double>("IBM_Close")[2] - 214.92) < 0.01));
    assert((
        std::fabs(res_vw.get_column<double>("IBM_Close")[2] - 214.92) < 0.01));
    assert((res_df.get_column<long>("IBM_Volume")[3] == 3116800));
    assert((res_vw.get_column<long>("IBM_Volume")[3] == 3116800));
}

// ----------------------------------------------------------------------------

static void test_get_n_smallest_data()  {

    std::cout << "\nTesting get_n_smallest_data( ) ..." << std::endl;

    typedef StdDataFrame64<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    auto        res_df =
        df.get_n_smallest_data<double, double, long>("IBM_Close", 5);
    const auto  res_vw =
        df.get_n_smallest_view<double, double, long>("IBM_Close", 5);

    assert(res_df.get_index().size() == 5);
    assert(res_vw.get_index().size() == 5);
    assert((res_df.get_index()[0] == "2002-10-09"));
    assert((res_vw.get_index()[0] == "2002-10-09"));
    assert((res_df.get_index()[3] == "2002-10-08"));
    assert((res_vw.get_index()[3] == "2002-10-08"));
    assert(res_df.get_column<double>("IBM_Low").size() == 5);
    assert(res_vw.get_column<double>("IBM_Low").size() == 5);
    assert(res_df.get_column<double>("IBM_Close").size() == 5);
    assert(res_vw.get_column<double>("IBM_Close").size() == 5);
    assert((
        std::fabs(res_df.get_column<double>("IBM_Close")[1] - 56.6) < 0.01));
    assert((
        std::fabs(res_vw.get_column<double>("IBM_Close")[1] - 56.6) < 0.01));
    assert((
        std::fabs(res_df.get_column<double>("IBM_Close")[2] - 56.86) < 0.01));
    assert((
        std::fabs(res_vw.get_column<double>("IBM_Close")[2] - 56.86) < 0.01));
    assert((res_df.get_column<long>("IBM_Volume")[3] == 14744500));
    assert((res_vw.get_column<long>("IBM_Volume")[3] == 14744500));
}

// ----------------------------------------------------------------------------

static void test_is_nan_mask()  {

    std::cout << "\nTesting is_nan_mask( ) ..." << std::endl;

    const double                nval = std::numeric_limits<double>::quiet_NaN();
    ULDataFrame                 df;
    std::vector<unsigned long>  idxvec =
        { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15 };
    std::vector<double>         dblvec =
        { 0, 15, -14, 2, 1, 12, 11, 8, 7, 6, 5, 4, 3, 9, 10};
    std::vector<double>         dblvec2 =
        { 100, 101, nval, 103, 104, 103.9, 106.55, 106.34, 1.8, nval, 112,
          111.5, 114, nval, nval};
    std::vector<double>         dblempty { };
    std::vector<double>         allnan =
        { nval, nval, nval, nval, nval, nval, nval, nval, nval, nval, nval,
          nval, nval, nval, nval };
    std::vector<std::string>    strvec =
        { "", "bb", "cc", "ww", "", "ff", "gg", "hh", "ii", "jj", "kk",
          "ll", "mm", "nn", "" };

    df.load_data(std::move(idxvec),
                 std::make_pair("dbl_col", dblvec),
                 std::make_pair("dbl_col_2", dblvec2),
                 std::make_pair("Empty Col", dblempty),
                 std::make_pair("All NaN Col", allnan),
                 std::make_pair("str_col", strvec));

    const auto  res1 = df.is_nan_mask<double>("dbl_col");

    assert((res1 ==
            std::vector<char>{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 }));

    const auto  res2 = df.is_nan_mask<double>("dbl_col", true);

    assert((res2 ==
            std::vector<char>{ 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1 }));

    const auto  res3 = df.is_nan_mask<double>("dbl_col_2");

    assert((res3 ==
            std::vector<char>{ 0, 0, 1, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 1, 1 }));

    const auto  res4 = df.is_nan_mask<double>("dbl_col_2", true);

    assert((res4 ==
            std::vector<char>{ 1, 1, 0, 1, 1, 1, 1, 1, 1, 0, 1, 1, 1, 0, 0 }));

    const auto  res5 = df.is_nan_mask<double>("All NaN Col", true);

    assert((res5 ==
            std::vector<char>{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 }));
}

// ----------------------------------------------------------------------------

static void test_is_infinity_mask()  {

    std::cout << "\nTesting is_infinity_mask( ) ..." << std::endl;

    const double                ival = std::numeric_limits<double>::infinity();
    ULDataFrame                 df;
    std::vector<unsigned long>  idxvec =
        { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15 };
    std::vector<double>         dblvec =
        { 0, 15, -14, 2, 1, 12, 11, 8, 7, 6, 5, 4, 3, 9, 10};
    std::vector<double>         dblvec2 =
        { 100, 101, ival, 103, 104, 103.9, 106.55, 106.34, 1.8, ival, 112,
          111.5, 114, ival, ival};
    std::vector<double>         dblempty { };
    std::vector<double>         allinfinity =
        { ival, ival, ival, ival, ival, ival, ival, ival, ival, ival, ival,
          ival, ival, ival, ival };
    std::vector<std::string>    strvec =
        { "", "bb", "cc", "ww", "", "ff", "gg", "hh", "ii", "jj", "kk",
          "ll", "mm", "nn", "" };

    df.load_data(std::move(idxvec),
                 std::make_pair("dbl_col", dblvec),
                 std::make_pair("dbl_col_2", dblvec2),
                 std::make_pair("All Infinity Col", allinfinity),
                 std::make_pair("str_col", strvec));
    df.load_column("Empty Col", std::move(dblempty),
                   nan_policy::dont_pad_with_nans);

    const auto  res1 = df.is_infinity_mask<double>("dbl_col");

    assert((res1 ==
            std::vector<char>{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 }));

    const auto  res2 = df.is_infinity_mask<double>("dbl_col", true);

    assert((res2 ==
            std::vector<char>{ 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1 }));

    const auto  res3 = df.is_infinity_mask<double>("dbl_col_2");

    assert((res3 ==
            std::vector<char>{ 0, 0, 1, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 1, 1 }));

    const auto  res4 = df.is_infinity_mask<double>("dbl_col_2", true);

    assert((res4 ==
            std::vector<char>{ 1, 1, 0, 1, 1, 1, 1, 1, 1, 0, 1, 1, 1, 0, 0 }));

    const auto  res5 = df.is_infinity_mask<double>("All Infinity Col", true);

    assert((res5 ==
            std::vector<char>{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 }));

    const auto  res6 = df.is_infinity_mask<double>("Empty Col");

    assert(res6.empty());
}

// ----------------------------------------------------------------------------

static void test_is_default_mask()  {

    std::cout << "\nTesting is_default_mask( ) ..." << std::endl;

    ULDataFrame                 df;
    std::vector<unsigned long>  idxvec =
        { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15 };
    std::vector<double>         dblvec =
        { 30, 15, -14, 2, 1, 12, 11, 8, 7, 6, 5, 4, 3, 9, 10};
    std::vector<double>         dblvec2 =
        { 100, 101, 0, 103, 104, 103.9, 106.55, 106.34, 1.8, 0, 112,
          111.5, 114, 0, 0};
    std::vector<double>         dblempty { };
    std::vector<double>         alldefault =
        { 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
    std::vector<std::string>    strvec =
        { "", "bb", "cc", "ww", "", "ff", "gg", "hh", "ii", "jj", "kk",
          "ll", "mm", "nn", "" };

    df.load_data(std::move(idxvec),
                 std::make_pair("dbl_col", dblvec),
                 std::make_pair("dbl_col_2", dblvec2),
                 std::make_pair("All Default Col", alldefault),
                 std::make_pair("str_col", strvec));
    df.load_column("Empty Col", std::move(dblempty),
                   nan_policy::dont_pad_with_nans);

    const auto  res1 = df.is_default_mask<double>("dbl_col");

    assert((res1 ==
            std::vector<char>{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 }));

    const auto  res2 = df.is_default_mask<double>("dbl_col", true);

    assert((res2 ==
            std::vector<char>{ 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1 }));

    const auto  res3 = df.is_default_mask<double>("dbl_col_2");

    assert((res3 ==
            std::vector<char>{ 0, 0, 1, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 1, 1 }));

    const auto  res4 = df.is_default_mask<double>("dbl_col_2", true);

    assert((res4 ==
            std::vector<char>{ 1, 1, 0, 1, 1, 1, 1, 1, 1, 0, 1, 1, 1, 0, 0 }));

    const auto  res5 = df.is_default_mask<double>("All Default Col", true);

    assert((res5 ==
            std::vector<char>{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 }));

    const auto  res6 = df.is_default_mask<double>("Empty Col");

    assert(res6.empty());

    const auto  res7 = df.is_default_mask<std::string>("str_col");

    assert((res7 ==
            std::vector<char>{ 1, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1 }));
}

// ----------------------------------------------------------------------------

static void test_SkewVisitor()  {

    std::cout << "\nTesting SkewVisitor{ } ..." << std::endl;

    ULDataFrame                 df;
    std::vector<unsigned long>  idxvec =
        { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15 };
    std::vector<double>         dblvec =
        { 2.2, 4, 5, 15.5, 7, 8, 4.4, 12, 12.6, 11, 6.8, 5.5, 10.1, 9.8, 1.2 };
    std::vector<double>         dblvec2 =
        { 100, 101, 0, 103, 104, 103.9, 106.55, 106.34, 1.8, 0, 112,
          111.5, 114, 1.2, 3.3 };

    df.load_data(std::move(idxvec),
                 std::make_pair("dbl_col", dblvec),
                 std::make_pair("dbl_col_2", dblvec2));

    SkewVisitor<double, unsigned long>  skew;

    df.visit<double>("dbl_col", skew);
    assert(std::fabs(skew.get_result() - 0.2049) < 0.0001);
    df.visit<double>("dbl_col_2", skew);
    assert(std::fabs(skew.get_result() - -0.6896) < 0.0001);
}

// ----------------------------------------------------------------------------

static void test_KurtosisVisitor()  {

    std::cout << "\nTesting KurtosisVisitor{ } ..." << std::endl;

    ULDataFrame                 df;
    std::vector<unsigned long>  idxvec =
        { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15 };
    std::vector<double>         dblvec =
        { 2.2, 4, 5, 15.5, 7, 8, 4.4, 12, 12.6, 11, 6.8, 5.5, 10.1, 9.8, 1.2 };
    std::vector<double>         dblvec2 =
        { 100, 101, 0, 103, 104, 103.9, 106.55, 106.34, 1.8, 0, 112,
          111.5, 114, 1.2, 3.3 };

    df.load_data(std::move(idxvec),
                 std::make_pair("dbl_col", dblvec),
                 std::make_pair("dbl_col_2", dblvec2));

    KurtosisVisitor<double, unsigned long>  kurt;

    df.visit<double>("dbl_col", kurt);
    assert(std::fabs(kurt.get_result() - -0.8557) < 0.0001);
    df.visit<double>("dbl_col_2", kurt);
    assert(std::fabs(kurt.get_result() - -1.4976) < 0.0001);
}

// ----------------------------------------------------------------------------

static void test_ConfIntervalVisitor()  {

    std::cout << "\nTesting ConfIntervalVisitor{ } ..." << std::endl;

    using StrDataFrame = StdDataFrame<std::string>;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
    df.load_column("Extra Col",
                   std::vector<double> { 5.1, 4.9, 5.0, 5.3, 5.2, 4.8 },
                   nan_policy::dont_pad_with_nans);

    ConfIntervalVisitor<double, std::string>    ci_v1 { 0.95 };

    df.single_act_visit<double>("Extra Col", ci_v1);
    assert(std::fabs(ci_v1.get_error_margin() - 0.149697) < 0.000001);
    assert(std::fabs(ci_v1.get_result().first - 4.9003) < 0.0001);
    assert(std::fabs(ci_v1.get_result().second - 5.1997) < 0.0001);

    ConfIntervalVisitor<double, std::string>    ci_v2 { 0.96 };

    df.single_act_visit<double>("Extra Col", ci_v2);
    assert(std::fabs(ci_v2.get_error_margin() - 0.159023) < 0.000001);
    assert(std::fabs(ci_v2.get_result().first - 4.89098) < 0.00001);
    assert(std::fabs(ci_v2.get_result().second - 5.20902) < 0.00001);

    coni_v<double, std::string> ci_v3 { 0.99 };

    df.single_act_visit<double>("IBM_Close", ci_v3);
    assert(std::fabs(ci_v3.get_error_margin() - 1.39119) < 0.00001);
    assert(std::fabs(ci_v3.get_result().first - 128.601) < 0.001);
    assert(std::fabs(ci_v3.get_result().second - 131.383) < 0.001);

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    std::vector<ary_col_t>  ary_md_x  {
        { 22.1, 1013.2, 55.4 }, { 21.8, 1012.8, 57.1 }, { 23.4, 1014.5, 53.2 },
        { 22.7, 1013.9, 56.8 }, { 21.5, 1012.1, 58.3 }, { 23.1, 1014.1, 54.6 },
        { 22.9, 1013.7, 55.9 }, { 21.2, 1011.8, 59.1 }, { 23.8, 1015.0, 52.7 },
        { 22.5, 1013.4, 56.2 },
    };
    std::vector<vec_col_t>  vec_md_x  {
        { 22.1, 1013.2, 55.4 }, { 21.8, 1012.8, 57.1 }, { 23.4, 1014.5, 53.2 },
        { 22.7, 1013.9, 56.8 }, { 21.5, 1012.1, 58.3 }, { 23.1, 1014.1, 54.6 },
        { 22.9, 1013.7, 55.9 }, { 21.2, 1011.8, 59.1 }, { 23.8, 1015.0, 52.7 },
        { 22.5, 1013.4, 56.2 },
    };

    df.load_column<ary_col_t>("ARY MD COL", std::move(ary_md_x),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC MD COL", std::move(vec_md_x),
                              nan_policy::dont_pad_with_nans);

    ConfIntervalVisitor<ary_col_t, std::string> ary_ci_v;
    ConfIntervalVisitor<vec_col_t, std::string> vec_ci_v;

    df.single_act_visit<ary_col_t>("ARY MD COL", ary_ci_v);
    df.single_act_visit<vec_col_t>("VEC MD COL", vec_ci_v);

    assert(ary_ci_v.get_error_margin().size() == dim);
    assert(std::fabs(ary_ci_v.get_error_margin()[0] - 0.522667) < 0.000001);
    assert(std::fabs(ary_ci_v.get_error_margin()[2] - 1.27024) < 0.00001);
    assert(vec_ci_v.get_error_margin().size() == dim);
    assert(std::fabs(vec_ci_v.get_error_margin()[0] - 0.522667) < 0.000001);
    assert(std::fabs(vec_ci_v.get_error_margin()[2] - 1.27024) < 0.00001);

    assert(ary_ci_v.get_result().first.size() == dim);
    assert(ary_ci_v.get_result().second.size() == dim);
    assert(std::fabs(ary_ci_v.get_result().first[0] - 21.9773) < 0.0001);
    assert(std::fabs(ary_ci_v.get_result().first[2] - 54.6598) < 0.0001);
    assert(std::fabs(ary_ci_v.get_result().second[0] - 23.0227) < 0.0001);
    assert(std::fabs(ary_ci_v.get_result().second[2] - 57.2002) < 0.0001);
    assert(vec_ci_v.get_result().first.size() == dim);
    assert(vec_ci_v.get_result().second.size() == dim);
    assert(std::fabs(vec_ci_v.get_result().first[0] - 21.9773) < 0.0001);
    assert(std::fabs(vec_ci_v.get_result().first[2] - 54.6598) < 0.0001);
    assert(std::fabs(vec_ci_v.get_result().second[0] - 23.0227) < 0.0001);
    assert(std::fabs(vec_ci_v.get_result().second[2] - 57.2002) < 0.0001);
}

// ----------------------------------------------------------------------------

static void test_CoeffVariationVisitor()  {

    std::cout << "\nTesting ConfIntervalVisitor{ } ..." << std::endl;

    using StrDataFrame = StdDataFrame<std::string>;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
    df.load_column("Extra Col",
                   std::vector<double> { 5.1, 4.9, 5.0, 5.3, 5.2, 4.8 },
                   nan_policy::dont_pad_with_nans);

    CoeffVariationVisitor<double, std::string>    cv_v1;

    df.single_act_visit<double>("Extra Col", cv_v1);
    assert(std::fabs(cv_v1.get_result() - 0.037046) < 0.000001);

    cffv_v<double, std::string> cv_v2;

    df.single_act_visit<double>("IBM_Close", cv_v2);
    assert(std::fabs(cv_v2.get_result() - 0.294703) < 0.000001);

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    std::vector<ary_col_t>  ary_md_x  {
        { 22.1, 1013.2, 55.4 }, { 21.8, 1012.8, 57.1 }, { 23.4, 1014.5, 53.2 },
        { 22.7, 1013.9, 56.8 }, { 21.5, 1012.1, 58.3 }, { 23.1, 1014.1, 54.6 },
        { 22.9, 1013.7, 55.9 }, { 21.2, 1011.8, 59.1 }, { 23.8, 1015.0, 52.7 },
        { 22.5, 1013.4, 56.2 },
    };
    std::vector<vec_col_t>  vec_md_x  {
        { 22.1, 1013.2, 55.4 }, { 21.8, 1012.8, 57.1 }, { 23.4, 1014.5, 53.2 },
        { 22.7, 1013.9, 56.8 }, { 21.5, 1012.1, 58.3 }, { 23.1, 1014.1, 54.6 },
        { 22.9, 1013.7, 55.9 }, { 21.2, 1011.8, 59.1 }, { 23.8, 1015.0, 52.7 },
        { 22.5, 1013.4, 56.2 },
    };

    df.load_column<ary_col_t>("ARY MD COL", std::move(ary_md_x),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC MD COL", std::move(vec_md_x),
                              nan_policy::dont_pad_with_nans);

    CoeffVariationVisitor<ary_col_t, std::string>   ary_cv_v;
    CoeffVariationVisitor<vec_col_t, std::string>   vec_cv_v;

    df.single_act_visit<ary_col_t>("ARY MD COL", ary_cv_v);
    df.single_act_visit<vec_col_t>("VEC MD COL", vec_cv_v);

    assert(ary_cv_v.get_result().size() == dim);
    assert(std::fabs(ary_cv_v.get_result()[0] - 0.037479) < 0.000001);
    assert(std::fabs(ary_cv_v.get_result()[1] - 0.00099899) < 0.00000001);
    assert(std::fabs(ary_cv_v.get_result()[2] - 0.036643) < 0.000001);

    assert(vec_cv_v.get_result().size() == dim);
    assert(std::fabs(vec_cv_v.get_result()[0] - 0.037479) < 0.000001);
    assert(std::fabs(vec_cv_v.get_result()[1] - 0.00099899) < 0.00000001);
    assert(std::fabs(vec_cv_v.get_result()[2] - 0.036643) < 0.000001);
}

// ----------------------------------------------------------------------------

static void test_gen_join()  {

    std::cout << "\nTesting gen_join( ) ..." << std::endl;

    std::vector<unsigned long>  idx = {
        123450, 123451, 123452, 123453, 123454, 123455, 123456, 123457, 123458,
        123459, 123460, 123461, 123462, 123466
    };
    std::vector<double>         d1 =
        { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14 };
    std::vector<double>         d2 =
        { 8, 9, 10, 11, 12, 13, 14, 20, 22, 23, 30, 31, 32, 1.89 };
    std::vector<double>         d3 =
        { 15, 16, 15, 18, 19, 16, 21, 0.34, 1.56, 0.34, 2.3, 0.34, 19.0 };
    std::vector<int>            i1 = { 22, 23, 24, 25, 99 };
    ULDataFrame                 df;

    df.load_data(std::move(idx),
                 std::make_pair("col_1", d1),
                 std::make_pair("col_2", d2),
                 std::make_pair("col_3", d3),
                 std::make_pair("col_4", i1));

    auto    vw = df.get_view<double, int>(
                     { "col_1", "col_2", "col_3", "col_4" });

    std::vector<unsigned long>  idx2 = {
        123452, 123453, 123455, 123458, 123454, 223450, 223451, 223454, 223456,
        123459, 223459, 223460, 223461, 123466
    };
    std::vector<double>         d12 =
        { 11, 12, 13, 14, 15, 16, 17, 18, 19, 110, 111, 112, 113, 114 };
    std::vector<double>         d22 =
        { 8, 19, 110, 111, 9, 113, 114, 99, 122, 123, 130, 131, 20, 11.89 };
    std::vector<double>         d32 = {
        115, 116, 115, 118, 119, 116, 121, 10.34, 11.56, 10.34, 12.3, 10.34,
        119.0
    };
    std::vector<int>            i12 = { 122, 123, 124, 125, 199 };
    ULDataFrame                 df2;

    df2.load_data(std::move(idx2),
                  std::make_pair("xcol_1", d12),
                  std::make_pair("col_2", d22),
                  std::make_pair("xcol_3", d32),
                  std::make_pair("col_4", i12));

    auto    vw2 = df2.get_view<double, int>(
                      { "xcol_1", "col_2", "xcol_3", "col_4" });

    auto    predicate =
        [](const unsigned long &, const unsigned long &,
           const double &lhs_val, const double &rhs_val) -> gen_join_type  {
            if (lhs_val == rhs_val)
                return (gen_join_type::include_both);
            return (gen_join_type::no_match);
        };

    auto    inner_result =
        df.gen_join<decltype(df2),
                    double,
                    double,
                    decltype(predicate),
                    double,
                    int>(df2, "col_2", "col_2", predicate);
    auto    inner_result_vw =
        vw.gen_join<decltype(df2),
                    double,
                    double,
                    decltype(predicate),
                    double,
                    int>(df2, "col_2", "col_2", predicate);

    assert(inner_result.get_index().size() == 1);
    assert(inner_result.get_column<double>("xcol_1")[0] == 11.0);
    assert(inner_result.get_column<double>("xcol_3")[0] == 115.0);
    assert(inner_result.get_column<int>("lhs.col_4")[0] == 22);
    assert(inner_result.get_column<unsigned long>("rhs.INDEX")[0] == 123452);
    assert(inner_result.get_column<unsigned long>("lhs.INDEX")[0] == 123450);

    assert(inner_result_vw.get_index().size() == 1);
    assert(inner_result_vw.get_column<double>("col_1")[0] == 1.0);
    assert(inner_result_vw.get_column<int>("lhs.col_4")[0] == 22);
    assert(inner_result_vw.get_column<unsigned long>("rhs.INDEX")[0] == 123452);

    auto    predicate2 =
        [](const unsigned long &, const unsigned long &,
           const double &lhs_val, const double &rhs_val) -> gen_join_type  {
            if (lhs_val == rhs_val)
                return (gen_join_type::include_both);
            return (gen_join_type::include_right);
        };

    auto    result_vw2 =
        vw.gen_join<decltype(df2),
                    double,
                    double,
                    decltype(predicate2),
                    double,
                    int>(df2, "col_2", "col_2", predicate2);

    assert(result_vw2.get_index().size() == 14);
    assert(result_vw2.get_column<double>("xcol_1")[0] == 11.0);
    assert(result_vw2.get_column<double>("xcol_1")[7] == 18.0);
    assert(result_vw2.get_column<double>("xcol_1")[13] == 114.0);
    assert(result_vw2.get_column<double>("xcol_3")[0] == 115.0);
    assert(result_vw2.get_column<double>("xcol_3")[10] == 12.3);
    assert(result_vw2.get_column<int>("lhs.col_4")[0] == 22);
    assert(result_vw2.get_column<int>("lhs.col_4")[6] == 0);
    assert(result_vw2.get_column<int>("lhs.col_4")[12] == 0);
    assert(result_vw2.get_column<int>("rhs.col_4")[0] == 122);
    assert(result_vw2.get_column<int>("rhs.col_4")[6] == 0);
    assert(result_vw2.get_column<int>("rhs.col_4")[12] == 0);
    assert(result_vw2.get_column<unsigned long>("rhs.INDEX")[0] == 123452);
    assert(result_vw2.get_column<unsigned long>("lhs.INDEX")[0] == 123450);
    assert(result_vw2.get_column<unsigned long>("lhs.INDEX")[8] == 0 );

    auto    predicate3 =
        [](const unsigned long &, const unsigned long &,
           const int &col_4, const double &xcol_1) -> gen_join_type  {
            if ((col_4 < 23 && col_4 != 0) || xcol_1 > 112.0)
                return (gen_join_type::include_both);
            return (gen_join_type::no_match);
        };
    auto    result_vw3 =
        vw.gen_join<ULDataFrame,
                    int,
                    double,
                    decltype(predicate3),
                    double,
                    int>(df2, "col_4", "xcol_1", predicate3);

    assert(result_vw3.get_index().size() == 3);
    assert(result_vw3.get_column<double>("xcol_1")[0] == 11.0);
    assert(result_vw3.get_column<double>("xcol_1")[1] == 113.0);
    assert(result_vw3.get_column<double>("xcol_1")[2] == 114.0);
    assert(result_vw3.get_column<unsigned long>("lhs.INDEX")[0] == 123450);
    assert(result_vw3.get_column<unsigned long>("lhs.INDEX")[1] == 123462);
    assert(result_vw3.get_column<unsigned long>("lhs.INDEX")[2] == 123466);
    assert(result_vw3.get_column<unsigned long>("rhs.INDEX")[0] == 123452);
    assert(result_vw3.get_column<unsigned long>("rhs.INDEX")[1] == 223461);
    assert(result_vw3.get_column<unsigned long>("rhs.INDEX")[2] == 123466);
    assert(result_vw3.get_column<int>("lhs.col_4")[0] == 22);
    assert(result_vw3.get_column<int>("lhs.col_4")[1] == 0);
    assert(result_vw3.get_column<int>("lhs.col_4")[2] == 0);
    assert(result_vw3.get_column<int>("rhs.col_4")[0] == 122);
    assert(result_vw3.get_column<int>("rhs.col_4")[1] == 0);
    assert(result_vw3.get_column<int>("rhs.col_4")[2] == 0);
    assert(result_vw3.get_column<double>("lhs.col_2")[0] == 8.0);
    assert(result_vw3.get_column<double>("lhs.col_2")[1] == 32.0);
    assert(result_vw3.get_column<double>("lhs.col_2")[2] == 1.89);
    assert(result_vw3.get_column<double>("rhs.col_2")[0] == 8.0);
    assert(result_vw3.get_column<double>("rhs.col_2")[1] == 20.0);
    assert(result_vw3.get_column<double>("rhs.col_2")[2] == 11.89);
    assert(result_vw3.get_column<double>("col_3")[0] == 15.0);
    assert(result_vw3.get_column<double>("col_3")[1] == 19.0);
    assert(std::isnan(result_vw3.get_column<double>("col_3")[2]));
    assert(result_vw3.get_column<double>("xcol_3")[0] == 115.0);
    assert(result_vw3.get_column<double>("xcol_3")[1] == 119.0);
    assert(std::isnan(result_vw3.get_column<double>("xcol_3")[2]));

    // Now join only by index
    //
    auto    pred_by_idx =
        []
        (const unsigned long &lhs_idx,
         const unsigned long &rhs_idx) -> gen_join_type  {
            if (lhs_idx == rhs_idx)  return (gen_join_type::include_both);
            return (gen_join_type::no_match);
        };
    auto    res_by_idx =
        df.gen_join<ULDataFrame,
                    decltype(pred_by_idx),
                    double,
                    int>(df2, pred_by_idx);

    // res_by_idx.write<std::ostream, unsigned long, double, int>
    //     (std::cout, io_format::pretty_prt, { .precision = 3 });

    assert(res_by_idx.get_index().size() == 3);
    assert(res_by_idx.get_column<double>("xcol_1")[0] == 15.0);
    assert(res_by_idx.get_column<double>("xcol_1")[1] == 110.0);
    assert(res_by_idx.get_column<double>("xcol_1")[2] == 114.0);
    assert(res_by_idx.get_column<double>("xcol_3")[0] == 119.0);
    assert(res_by_idx.get_column<double>("xcol_3")[1] == 10.34);
    assert(std::isnan(res_by_idx.get_column<double>("xcol_3")[2]));
    assert(res_by_idx.get_column<unsigned long>("lhs.INDEX")[0] == 123454);
    assert(res_by_idx.get_column<unsigned long>("lhs.INDEX")[1] == 123459);
    assert(res_by_idx.get_column<unsigned long>("lhs.INDEX")[2] == 123466);
    assert(res_by_idx.get_column<unsigned long>("rhs.INDEX")[0] == 123454);
    assert(res_by_idx.get_column<unsigned long>("rhs.INDEX")[1] == 123459);
    assert(res_by_idx.get_column<unsigned long>("rhs.INDEX")[2] == 123466);
    assert(res_by_idx.get_column<int>("lhs.col_4")[0] == 99);
    assert(res_by_idx.get_column<int>("lhs.col_4")[1] == 0);
    assert(res_by_idx.get_column<int>("lhs.col_4")[2] == 0);
    assert(res_by_idx.get_column<double>("rhs.col_2")[0] == 9.0);
    assert(res_by_idx.get_column<double>("rhs.col_2")[1] == 123.0);
    assert(res_by_idx.get_column<double>("rhs.col_2")[2] == 11.89);
    assert(res_by_idx.get_column<double>("lhs.col_2")[0] == 12.0);
    assert(res_by_idx.get_column<double>("lhs.col_2")[1] == 23.0);
    assert(res_by_idx.get_column<double>("lhs.col_2")[2] == 1.89);
}

// -----------------------------------------------------------------------------

static void test_gen_join2()  {

    std::cout << "\nTesting gen_join( ) two columns ..." << std::endl;

    // Reuse the same frames as test_gen_join() so the two tests
    // are easy to compare side-by-side.
    //
    std::vector<unsigned long>  idx = {
        123450, 123451, 123452, 123453, 123454, 123455, 123456, 123457, 123458,
        123459, 123460, 123461, 123462, 123466
    };
    std::vector<double>         d1 =
        { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14 };
    std::vector<double>         d2 =
        { 8, 9, 10, 11, 12, 13, 14, 20, 22, 23, 30, 31, 32, 1.89 };
    std::vector<double>         d3 =
        { 15, 16, 15, 18, 19, 16, 21, 0.34, 1.56, 0.34, 2.3, 0.34, 19.0 };
    std::vector<int>            i1 = { 22, 23, 24, 25, 99 };
    ULDataFrame                 df;

    df.load_data(std::move(idx),
                 std::make_pair("col_1", d1),
                 std::make_pair("col_2", d2),
                 std::make_pair("col_3", d3),
                 std::make_pair("col_4", i1));

    std::vector<unsigned long>  idx2 = {
        123452, 123453, 123455, 123458, 123454, 223450, 223451, 223454, 223456,
        123459, 223459, 223460, 223461, 123466
    };
    std::vector<double>         d12 =
        { 11, 12, 13, 14, 15, 16, 17, 18, 19, 110, 111, 112, 113, 114 };
    std::vector<double>         d22 =
        { 8, 19, 110, 111, 9, 113, 114, 99, 122, 123, 130, 131, 20, 11.89 };
    std::vector<double>         d32 = {
        115, 116, 115, 118, 119, 116, 121, 10.34, 11.56, 10.34, 12.3, 10.34,
        119.0
    };
    std::vector<int>            i12 = { 122, 123, 124, 125, 199 };
    ULDataFrame                 df2;

    df2.load_data(std::move(idx2),
                  std::make_pair("xcol_1", d12),
                  std::make_pair("col_2", d22),
                  std::make_pair("xcol_3", d32),
                  std::make_pair("col_4", i12));

    // Predicate 1 — pure inner join.
    // Both column pairs must satisfy their condition simultaneously:
    //   col_2 (lhs) == col_2 (rhs)   AND   col_1 (lhs) < 10
    // Only position 0 qualifies (lhs col_2=8 == rhs col_2=8, lhs col_1=1<10).
    //
    auto    pred_1 =
        [](const unsigned long &, const unsigned long &,
           const double &lhs_col2, const double &rhs_col2,
           const double &lhs_col1, const double &) -> gen_join_type  {
            if (lhs_col2 == rhs_col2 && lhs_col1 < 10.0)
                return (gen_join_type::include_both);
            return (gen_join_type::no_match);
        };

    auto    result_1 {
        df.gen_join<decltype(df2),
                    double, double,  // lhs_col2, rhs_col2 types
                    double, double,  // lhs_col1, rhs_col1 types
                    decltype(pred_1),
                    double,
                    int>(df2,
                         "col_2", "col_2",   // first column pair
                         "col_1", "xcol_1",  // second column pair
                         pred_1)
    };

    // col_2 is the same name on both sides -> lhs.col_2 / rhs.col_2
    // col_1 only exists on lhs, xcol_1 only on rhs -> no prefix needed
    //
    assert(result_1.get_index().size() == 1);
    assert(result_1.get_column<unsigned long>("lhs.INDEX")[0] == 123450UL);
    assert(result_1.get_column<unsigned long>("rhs.INDEX")[0] == 123452UL);
    assert(result_1.get_column<double>("col_1")[0] == 1.0);
    assert(result_1.get_column<double>("xcol_1")[0] == 11.0);
    assert(result_1.get_column<double>("lhs.col_2")[0] == 8.0);
    assert(result_1.get_column<double>("rhs.col_2")[0] == 8.0);
    assert(result_1.get_column<double>("xcol_3")[0] == 115.0);
    assert(result_1.get_column<double>("col_3")[0] == 15.0);

    // Predicate 2 — three distinct outcomes.
    // include_both  when lhs col_2 == rhs col_2  (position 0 only)
    // include_left  when lhs col_1 < rhs xcol_1  (positions 1-13, always true
    //               because d1 tops out at 14 and d12 starts at 11 with d12[0]
    //               already > d1[0]; positions 1+ all have d1<d12)
    // include_right never fires here (lhs col_1 is always < rhs xcol_1 when
    //               the col_2 condition doesn't hold), so we get 14 rows:
    //               1 both + 13 left.
    //
    auto    pred_2 =
        [](const unsigned long &, const unsigned long &,
           const double &lhs_col2, const double &rhs_col2,
           const double &lhs_col1, const double &rhs_xcol1) -> gen_join_type  {
            if (lhs_col2 == rhs_col2)
                return (gen_join_type::include_both);
            if (lhs_col1 < rhs_xcol1)
                return (gen_join_type::include_left);
            return (gen_join_type::include_right);
        };

    auto    result_2 {
        df.gen_join<decltype(df2),
                    double, double,  // lhs_col2, rhs_col2 types
                    double, double,  // lhs_col1, rhs_xcol1 types
                    decltype(pred_2),
                    double,
                    int>(df2,
                         "col_2", "col_2",
                         "col_1", "xcol_1",
                         pred_2)
    };

    assert(result_2.get_index().size() == 14);

    // row 0: include_both (lhs col_2[0]=8 == rhs col_2[0]=8)
    //
    assert(result_2.get_column<unsigned long>("lhs.INDEX")[0] == 123450UL);
    assert(result_2.get_column<unsigned long>("rhs.INDEX")[0] == 123452UL);
    assert(result_2.get_column<double>("col_1")[0] == 1.0);
    assert(result_2.get_column<double>("xcol_1")[0] == 11.0);
    assert(result_2.get_column<double>("lhs.col_2")[0] == 8.0);
    assert(result_2.get_column<double>("rhs.col_2")[0] == 8.0);

    // row 1: include_left (lhs col_1[1]=2 < rhs xcol_1[1]=12, col_2 mismatch)
    //
    assert(result_2.get_column<unsigned long>("lhs.INDEX")[1] == 123451UL);
    assert(result_2.get_column<unsigned long>("rhs.INDEX")[1] == 0UL);
    assert(result_2.get_column<double>("col_1")[1] == 2.0);
    assert(std::isnan(result_2.get_column<double>("xcol_1")[1]));
    assert(result_2.get_column<double>("lhs.col_2")[1] == 9.0);
    assert(std::isnan(result_2.get_column<double>("rhs.col_2")[1]));

    // row 7: include_left — verify mid-sequence
    //
    assert(result_2.get_column<unsigned long>("lhs.INDEX")[7] == 123457UL);
    assert(result_2.get_column<unsigned long>("rhs.INDEX")[7] == 0UL);
    assert(result_2.get_column<double>("col_1")[7] == 8.0);
    assert(std::isnan(result_2.get_column<double>("xcol_1")[7]));
    assert(result_2.get_column<double>("lhs.col_2")[7] == 20.0);
    assert(std::isnan(result_2.get_column<double>("rhs.col_2")[7]));

    // row 13: include_left — last row
    //
    assert(result_2.get_column<unsigned long>("lhs.INDEX")[13] == 123466UL);
    assert(result_2.get_column<unsigned long>("rhs.INDEX")[13] == 0UL);
    assert(result_2.get_column<double>("col_1")[13] == 14.0);
    assert(std::isnan(result_2.get_column<double>("xcol_1")[13]));
    assert(result_2.get_column<double>("lhs.col_2")[13] == 1.89);
    assert(std::isnan(result_2.get_column<double>("rhs.col_2")[13]));

    // Columns not involved in the predicate are still carried through
    // by join_helper_common_: col_3 (lhs-only), xcol_3 (rhs-only),
    // and col_4 (present in both -> lhs.col_4 / rhs.col_4).
    //
    assert(result_2.get_column<double>("col_3")[0] == 15.0);
    assert(result_2.get_column<double>("col_3")[1] == 16.0);
    assert(std::isnan(result_2.get_column<double>("xcol_3")[1]));
    assert(result_2.get_column<int>("lhs.col_4")[0] == 22);
    assert(result_2.get_column<int>("lhs.col_4")[1] == 23);
    assert(result_2.get_column<int>("rhs.col_4")[0] == 122);
    assert(result_2.get_column<int>("rhs.col_4")[1] == 0);
}

// -----------------------------------------------------------------------------

static void test_ChiSquaredTestVisitor()  {

    std::cout << "\nTesting ChiSquaredTestVisitor{ } ..." << std::endl;

    std::vector<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454 };
    std::vector<double>         ob1 = { 1, 2, 3, 4, 5 };
    std::vector<double>         ex1 = { 8, 9, 10, 11, 12 };
    std::vector<double>         ob2 = { 5, 18, 42, 27, 8 };
    std::vector<double>         ex2 = { 8, 20, 36, 24, 12 };
    std::vector<double>         ob3 = { 2, 5, 6, 8, 4 };
    std::vector<double>         ex3 = { 5, 5, 5, 5, 5 };
    ULDataFrame                 df;

    df.load_data(std::move(idx),
                 std::make_pair("observation 1", ob1),
                 std::make_pair("expected 1", ex1),
                 std::make_pair("observation 2", ob2),
                 std::make_pair("expected 2", ex2),
                 std::make_pair("observation 3", ob3),
                 std::make_pair("expected 3", ex3));

    ChiSquaredTestVisitor<double>   chi;

    df.single_act_visit<double, double>("observation 1", "expected 1", chi);
    assert(std::fabs(chi.get_result() - 25.0073) < 0.0001);
    assert(chi.get_p_value(4) < 0.0000000001);

    df.single_act_visit<double, double>("observation 2", "expected 2", chi);
    assert(std::fabs(chi.get_result() - 4.0333) < 0.0001);
    assert(std::fabs(chi.get_p_value(4) - 0.4953) < 0.0001);

    df.single_act_visit<double, double>("observation 3", "expected 3", chi);
    assert(std::fabs(chi.get_result() - 4.0) < 0.0001);
    assert(std::fabs(chi.get_p_value(4) - 0.5) < 0.0001);

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    std::vector<ary_col_t>  ary_observed  {
        { 18.0, 10.0, 30.0 }, { 22.0, 20.0, 20.0 }, { 19.0, 15.0, 33.0 },
        { 21.0, 18.0, 16.0 }, { 20.0, 20.0, 41.0 },
    };
    std::vector<vec_col_t>  vec_observed  {
        { 18.0, 10.0, 30.0 }, { 22.0, 20.0, 20.0 }, { 19.0, 15.0, 33.0 },
        { 21.0, 18.0, 16.0 }, { 20.0, 20.0, 41.0 },
    };
    std::vector<ary_col_t>  ary_expected  {
        { 20.0, 16.6667, 28.0 }, { 20.0, 16.6667, 21.0 },
        { 20.0, 16.6667, 35.0 }, { 20.0, 16.6667, 14.0 },
        { 20.0, 16.6667, 42.0 },
    };
    std::vector<vec_col_t>  vec_expected  {
        { 20.0, 16.6667, 28.0 }, { 20.0, 16.6667, 21.0 },
        { 20.0, 16.6667, 35.0 }, { 20.0, 16.6667, 14.0 },
        { 20.0, 16.6667, 42.0 },
    };

    df.load_column<ary_col_t>("ARY OBSV", std::move(ary_observed),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC OBSV", std::move(vec_observed),
                              nan_policy::dont_pad_with_nans);
    df.load_column<ary_col_t>("ARY EXPT", std::move(ary_expected),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC EXPT", std::move(vec_expected),
                              nan_policy::dont_pad_with_nans);

    ChiSquaredTestVisitor<ary_col_t>    ary_chi;
    ChiSquaredTestVisitor<vec_col_t>    vec_chi;

    df.single_act_visit<ary_col_t, ary_col_t>("ARY OBSV", "ARY EXPT", ary_chi);
    df.single_act_visit<vec_col_t, vec_col_t>("VEC OBSV", "VEC EXPT", vec_chi);

    assert(ary_chi.get_result().size() == dim);
    assert(ary_chi.get_p_value(4).size() == dim);
    assert(ary_chi.get_p_value({ 4, 4, 4 }).size() == dim);

    assert(vec_chi.get_result().size() == dim);
    assert(vec_chi.get_p_value(4).size() == dim);
    assert(vec_chi.get_p_value({ 4, 4, 4 }).size() == dim);

    assert(std::fabs(ary_chi.get_result()[0] - 0.5) < 0.01);
    assert(std::fabs(ary_chi.get_result()[2] - 0.614286) < 0.000001);
    assert(std::fabs(ary_chi.get_p_value(4)[0] - 0.892038) < 0.000001);
    assert(std::fabs(ary_chi.get_p_value(4)[1] - 0.461508) < 0.000001);
    assert(std::fabs(ary_chi.get_p_value(4)[2] - 0.884353) < 0.000001);
    assert(std::fabs(ary_chi.get_p_value({4,4,4})[0] - 0.892038) < 0.000001);
    assert(std::fabs(ary_chi.get_p_value({4,4,4})[1] - 0.461508) < 0.000001);
    assert(std::fabs(ary_chi.get_p_value({4,4,4})[2] - 0.884353) < 0.000001);

    assert(std::fabs(vec_chi.get_result()[0] - 0.5) < 0.01);
    assert(std::fabs(vec_chi.get_result()[2] - 0.614286) < 0.000001);
    assert(std::fabs(vec_chi.get_p_value(4)[0] - 0.892038) < 0.000001);
    assert(std::fabs(vec_chi.get_p_value(4)[1] - 0.461508) < 0.000001);
    assert(std::fabs(vec_chi.get_p_value(4)[2] - 0.884353) < 0.000001);
    assert(std::fabs(vec_chi.get_p_value({4,4,4})[0] - 0.892038) < 0.000001);
    assert(std::fabs(vec_chi.get_p_value({4,4,4})[1] - 0.461508) < 0.000001);
    assert(std::fabs(vec_chi.get_p_value({4,4,4})[2] - 0.884353) < 0.000001);
}

// -----------------------------------------------------------------------------

static void test_get_matrix()  {

    std::cout << "\nTesting get_matrix( ) ..." << std::endl;

    ULDataFrame                 df;
    std::vector<unsigned long>  idxvec = { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 };
    std::vector<double>         dblvec = { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 };
    std::vector<double>         dblvec2 =
        { 10, 20, 30, 40, 50, 60, 70, 80, 90, 100 };
    std::vector<double>         dblvec3 =
        { 100, 200, 300, 400, 500, 600, 700, 800 };
    std::vector<double>         dblempty { };
    std::vector<int>            intvec = { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 };
    std::vector<std::string>    strvec =
        { "aa", "bb", "cc", "dd", "ee", "ff", "gg", "hh", "ii", "jj" };

    df.load_data(std::move(idxvec),
                 std::make_pair("dbl_col", dblvec),
                 std::make_pair("dbl_col_2", dblvec2),
                 std::make_pair("int_col", intvec),
                 std::make_pair("str_col", strvec));
    df.load_column("Empty Col", std::move(dblempty),
                   nan_policy::dont_pad_with_nans);
    df.load_column("dbl_col_3", std::move(dblvec3),
                   nan_policy::dont_pad_with_nans);

    const auto  matrix = df.get_matrix();

    // for (long r = 0; r < matrix.rows(); ++r)  {
    //     for (long c = 0; c < matrix.cols(); ++c)  {
    //         std::cout << matrix(r, c) << ", ";
    //     }
    //     std::cout << '\n';
    // }
    // std::cout << "\n\n";

    assert(matrix.cols() == 4);
    assert(matrix.rows() == 10);

    // dbl_col
    //
    assert(matrix(0, 0) == 1.0);
    assert(matrix(1, 0) == 2.0);
    assert(matrix(2, 0) == 3.0);
    assert(matrix(3, 0) == 4.0);
    assert(matrix(8, 0) == 9.0);
    assert(matrix(9, 0) == 10.0);

    // dbl_col_2
    //
    assert(matrix(0, 1) == 10.0);
    assert(matrix(1, 1) == 20.0);
    assert(matrix(2, 1) == 30.0);
    assert(matrix(3, 1) == 40.0);
    assert(matrix(8, 1) == 90.0);
    assert(matrix(9, 1) == 100.0);

    // Empty Col
    //
    assert(std::isnan(matrix(0, 2)));
    assert(std::isnan(matrix(1, 2)));
    assert(std::isnan(matrix(2, 2)));
    assert(std::isnan(matrix(3, 2)));
    assert(std::isnan(matrix(8, 2)));
    assert(std::isnan(matrix(9, 2)));

    // dbl_col_3
    //
    assert(matrix(0, 3) == 100.0);
    assert(matrix(1, 3) == 200.0);
    assert(matrix(2, 3) == 300.0);
    assert(matrix(3, 3) == 400.0);
    assert(std::isnan(matrix(8, 3)));
    assert(std::isnan(matrix(9, 3)));

    const auto  view = df.get_view<double, int, std::string>(
        { "dbl_col", "dbl_col_2", "int_col", "str_col",
          "Empty Col", "dbl_col_3" });
    const auto  matrix2 = view.get_matrix();


    assert(matrix2.cols() == 4);
    assert(matrix2.rows() == 10);

    // dbl_col
    //
    assert(matrix2(0, 0) == 1.0);
    assert(matrix2(1, 0) == 2.0);
    assert(matrix2(2, 0) == 3.0);
    assert(matrix2(3, 0) == 4.0);
    assert(matrix2(8, 0) == 9.0);
    assert(matrix2(9, 0) == 10.0);

    // dbl_col_2
    //
    assert(matrix2(0, 1) == 10.0);
    assert(matrix2(1, 1) == 20.0);
    assert(matrix2(2, 1) == 30.0);
    assert(matrix2(3, 1) == 40.0);
    assert(matrix2(8, 1) == 90.0);
    assert(matrix2(9, 1) == 100.0);

    // Empty Col
    //
    assert(std::isnan(matrix2(0, 2)));
    assert(std::isnan(matrix2(1, 2)));
    assert(std::isnan(matrix2(2, 2)));
    assert(std::isnan(matrix2(3, 2)));
    assert(std::isnan(matrix2(8, 2)));
    assert(std::isnan(matrix2(9, 2)));

    // dbl_col_3
    //
    assert(matrix2(0, 3) == 100.0);
    assert(matrix2(1, 3) == 200.0);
    assert(matrix2(2, 3) == 300.0);
    assert(matrix2(3, 3) == 400.0);
    assert(std::isnan(matrix2(8, 3)));
    assert(std::isnan(matrix2(9, 3)));
}

// ----------------------------------------------------------------------------

static void test_get_matrix_2()  {

    std::cout << "\nTesting get_matrix_2( ) ..." << std::endl;

    ULDataFrame                 df;
    std::vector<unsigned long>  idxvec = { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 };
    std::vector<double>         dblvec = { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 };
    std::vector<double>         dblvec2 =
        { 10, 20, 30, 40, 50, 60, 70, 80, 90, 100 };
    std::vector<double>         dblvec3 =
        { 100, 200, 300, 400, 500, 600, 700, 800 };
    std::vector<double>         dblempty { };
    std::vector<int>            intvec = { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 };
    std::vector<std::string>    strvec =
        { "aa", "bb", "cc", "dd", "ee", "ff", "gg", "hh", "ii", "jj" };

    df.load_data(std::move(idxvec),
                 std::make_pair("dbl_col", dblvec),
                 std::make_pair("dbl_col_2", dblvec2),
                 std::make_pair("int_col", intvec),
                 std::make_pair("str_col", strvec));
    df.load_column("Empty Col", std::move(dblempty),
                   nan_policy::dont_pad_with_nans);
    df.load_column("dbl_col_3", std::move(dblvec3),
                   nan_policy::dont_pad_with_nans);

    const auto  matrix =
        df.get_matrix({ "Empty Col", "dbl_col_3", "dbl_col_2"  });

    // for (long r = 0; r < matrix.rows(); ++r)  {
    //     for (long c = 0; c < matrix.cols(); ++c)  {
    //         std::cout << matrix(r, c) << ", ";
    //     }
    //     std::cout << '\n';
    // }
    // std::cout << "\n\n";

    assert(matrix.cols() == 3);
    assert(matrix.rows() == 10);

    // Empty Col
    //
    assert(std::isnan(matrix(0, 0)));
    assert(std::isnan(matrix(1, 0)));
    assert(std::isnan(matrix(2, 0)));
    assert(std::isnan(matrix(3, 0)));
    assert(std::isnan(matrix(8, 0)));
    assert(std::isnan(matrix(9, 0)));

    // dbl_col_3
    //
    assert(matrix(0, 1) == 100.0);
    assert(matrix(1, 1) == 200.0);
    assert(matrix(2, 1) == 300.0);
    assert(matrix(3, 1) == 400.0);
    assert(std::isnan(matrix(8, 1)));
    assert(std::isnan(matrix(9, 1)));

    // dbl_col_2
    //
    assert(matrix(0, 2) == 10.0);
    assert(matrix(1, 2) == 20.0);
    assert(matrix(2, 2) == 30.0);
    assert(matrix(3, 2) == 40.0);
    assert(matrix(8, 2) == 90.0);
    assert(matrix(9, 2) == 100.0);

    const auto  view = df.get_view<double, int, std::string>(
        { "dbl_col", "dbl_col_2", "int_col", "str_col",
          "Empty Col", "dbl_col_3" });
    const auto  matrix2 =
        view.get_matrix({ "Empty Col", "dbl_col_3", "dbl_col_2"  });


    assert(matrix2.cols() == 3);
    assert(matrix2.rows() == 10);

    // Empty Col
    //
    assert(std::isnan(matrix2(0, 0)));
    assert(std::isnan(matrix2(1, 0)));
    assert(std::isnan(matrix2(2, 0)));
    assert(std::isnan(matrix2(3, 0)));
    assert(std::isnan(matrix2(8, 0)));
    assert(std::isnan(matrix2(9, 0)));

    // dbl_col_3
    //
    assert(matrix2(0, 1) == 100.0);
    assert(matrix2(1, 1) == 200.0);
    assert(matrix2(2, 1) == 300.0);
    assert(matrix2(3, 1) == 400.0);
    assert(std::isnan(matrix2(8, 1)));
    assert(std::isnan(matrix2(9, 1)));

    // dbl_col_2
    //
    assert(matrix2(0, 2) == 10.0);
    assert(matrix2(1, 2) == 20.0);
    assert(matrix2(2, 2) == 30.0);
    assert(matrix2(3, 2) == 40.0);
    assert(matrix2(8, 2) == 90.0);
    assert(matrix2(9, 2) == 100.0);
}

// ----------------------------------------------------------------------------

static void test_ARIMAVisitor()  {

    std::cout << "\nTesting ARIMAVisitor{ } ..." << std::endl;

    std::vector<unsigned long>  idxvec = {
        1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13
    };
    std::vector<double>         col1 = {
        266.0, 145.9, 183.1, 119.3, 180.3, 168.5, 231.8, 224.5, 192.8, 122.9,
        336.5, 185.9, 194.3
    };
    std::vector<double>         oscil = {
        1.5, 1.8, 1.62, 1.78, 1.5, 1.68, 1.6, 1.8, 1.71, 1.9, 1.78, 1.84, 1.69
    };
    std::vector<double>         constant = {
        10.56, 10.56, 10.56, 10.56, 10.56, 10.56, 10.56, 10.56, 10.56, 10.56,
        10.56, 10.56, 10.56
    };
    std::vector<double>         increasing = {
        10.56, 10.68, 10.78, 10.90, 11.01, 11.45, 11.99, 12.01, 12.21, 12.35,
        12.67, 13.89, 13.01
    };
    std::vector<double>         decreasing = {
        10.56, 10.30, 10.12, 10.01, 9.80, 9.74, 9.41, 9.03, 9.0, 8.20,
        8.01, 7.9, 7.55
    };
    ULDataFrame                 df;

    df.load_data(std::move(idxvec),
                 std::make_pair("col1", col1),
                 std::make_pair("oscil", oscil),
                 std::make_pair("constant", constant),
                 std::make_pair("increasing", increasing),
                 std::make_pair("decreasing", decreasing));

    ARIMAVisitor<double>   ari;

    df.single_act_visit<double>("col1", ari);

    const auto  result1 = ari.get_result();

    assert(result1.size() == 3);
    assert(std::fabs(result1[0] - 245.745) < 0.001);
    assert(std::fabs(result1[1] - 197.122) < 0.001);
    assert(std::fabs(result1[2] - 219.314) < 0.001);

    df.single_act_visit<double>("oscil", ari);

    const auto  result2 = ari.get_result();

    assert(result2.size() == 3);
    assert(std::fabs(result2[0] - 1.76961) < 0.00001);
    assert(std::fabs(result2[1] - 1.66931) < 0.00001);
    assert(std::fabs(result2[2] - 1.74256) < 0.00001);

    try  {
        df.single_act_visit<double>("constant", ari);
    }
    catch (const NotFeasible &ex)  {
        std::cout << ex.what() << std::endl;
    }

    df.single_act_visit<double>("increasing", ari);

    const auto  result3 = ari.get_result();

    assert(result3.size() == 3);
    assert(std::fabs(result3[0] - 14.1842) < 0.0001);
    assert(std::fabs(result3[1] - 13.0033) < 0.0001);
    assert(std::fabs(result3[2] - 14.4171) < 0.0001);

    df.single_act_visit<double>("decreasing", ari);

    const auto  result4 = ari.get_result();

    assert(result4.size() == 3);
    assert(std::fabs(result4[0] - 7.40899) < 0.00001);
    assert(std::fabs(result4[1] - 7.2049) < 0.0001);
    assert(std::fabs(result4[2] - 7.09123) < 0.00001);

    // Now some real data
    //
    StrDataFrame    df2;

    try  {
        df2.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    ARIMAVisitor<double, std::string>   ari2 { 4 };

    df2.single_act_visit<double>("IBM_Close", ari2);

    const auto  result5 = ari2.get_result();

    assert(result5.size() == 4);
    assert(std::fabs(result5[0] - 111.63) < 0.001);
    assert(std::fabs(result5[1] - 111.658) < 0.001);
    assert(std::fabs(result5[2] - 111.657) < 0.001);
    assert(std::fabs(result5[3] - 111.658) < 0.001);
}

// ----------------------------------------------------------------------------

static void test_HWESForecastVisitor()  {

    std::cout << "\nTesting HWESForecastVisitor{ } ..." << std::endl;

    std::vector<unsigned long>  idxvec = {
        1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13
    };
    std::vector<double>         col1 = {
        266.0, 145.9, 183.1, 119.3, 180.3, 168.5, 231.8, 224.5, 192.8, 122.9,
        336.5, 185.9, 194.3
    };
    std::vector<double>         oscil = {
        1.5, 1.8, 1.62, 1.78, 1.5, 1.68, 1.6, 1.8, 1.71, 1.9, 1.78, 1.84, 1.69
    };
    std::vector<double>         constant = {
        10.56, 10.56, 10.56, 10.56, 10.56, 10.56, 10.56, 10.56, 10.56, 10.56,
        10.56, 10.56, 10.56
    };
    std::vector<double>         increasing = {
        10.56, 10.68, 10.78, 10.90, 11.01, 11.45, 11.99, 12.01, 12.21, 12.35,
        12.67, 13.89, 13.01
    };
    std::vector<double>         decreasing = {
        10.56, 10.30, 10.12, 10.01, 9.80, 9.74, 9.41, 9.03, 9.0, 8.20,
        8.01, 7.9, 7.55
    };
    ULDataFrame                 df;

    df.load_data(std::move(idxvec),
                 std::make_pair("col1", col1),
                 std::make_pair("oscil", oscil),
                 std::make_pair("constant", constant),
                 std::make_pair("increasing", increasing),
                 std::make_pair("decreasing", decreasing));

    HWESForecastVisitor<double>   hwes;

    df.single_act_visit<double>("col1", hwes);

    const auto  result1 = hwes.get_result();

    assert(result1.size() == 3);
    assert(std::fabs(result1[0] - 208.351) < 0.001);
    assert(std::fabs(result1[1] - 208.69) < 0.001);
    assert(std::fabs(result1[2] - 209.03) < 0.001);

    HWESForecastVisitor<double>   hwes2 { 3, 2 };

    df.single_act_visit<double>("oscil", hwes2);

    const auto  result2 = hwes2.get_result();

    assert(result2.size() == 3);
    assert(std::fabs(result2[0] - 1.90718) < 0.00001);
    assert(std::fabs(result2[1] - 1.74941) < 0.00001);
    assert(std::fabs(result2[2] - 1.93602) < 0.00001);

    df.single_act_visit<double>("constant", hwes);

    const auto  result3 = hwes.get_result();

    assert(result3.size() == 3);
    assert(std::fabs(result3[0] - 10.56) < 0.00001);
    assert(std::fabs(result3[1] - 10.56) < 0.00001);
    assert(std::fabs(result3[2] - 10.56) < 0.00001);

    df.single_act_visit<double>("increasing", hwes);

    const auto  result4 = hwes.get_result();

    assert(result4.size() == 3);
    assert(std::fabs(result4[0] - 13.4675) < 0.0001);
    assert(std::fabs(result4[1] - 13.6977) < 0.0001);
    assert(std::fabs(result4[2] - 13.928) < 0.0001);

    df.single_act_visit<double>("decreasing", hwes);

    const auto  result5 = hwes.get_result();

    assert(result5.size() == 3);
    assert(std::fabs(result5[0] - 7.41545) < 0.00001);
    assert(std::fabs(result5[1] - 7.16314) < 0.00001);
    assert(std::fabs(result5[2] - 6.91084) < 0.00001);

    // Now some real data
    //
    StrDataFrame    df2;

    try  {
        df2.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    HWESForecastVisitor<double, std::string>    hwes3 { 4 };

    df2.single_act_visit<double>("IBM_Close", hwes3);

    const auto  result6 = hwes3.get_result();

    assert(result6.size() == 4);
    assert(std::fabs(result6[0] - 109.264) < 0.001);
    assert(std::fabs(result6[1] - 108.313) < 0.001);
    assert(std::fabs(result6[2] - 107.361) < 0.001);
    assert(std::fabs(result6[3] - 106.41) < 0.001);

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3 };
    constexpr std::size_t   n { 24 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    std::vector<vec_col_t>  vec_col1(n, vec_col_t(dim));

    for (std::size_t t { 0 }; t < n; ++t)  {
        vec_col1[t][0] = 10.0 + 2.0 * t;   // dim 0: upward
        vec_col1[t][1] = 100.0 - 2.0 * t;  // dim 1: downward
        vec_col1[t][2] = 50.0;             // dim 2: flat
    }

    // Add a repeating additive seasonal pattern of period 12 to all dims
    // so the seasonal path is exercised meaningfully.
    //
    //
    const std::vector<double>   pattern {
        3, -3, 2, -2, 1, -1, 3, -3, 2, -2, 1, -1,
    };

    for (size_t t { 0 }; t < n; ++t)
        for (size_t d { 0 }; d < dim; ++d)
            vec_col1[t][d] += pattern[t % pattern.size()];

    std::vector<ary_col_t>  ary_col1(n);

    for (size_t t { 0 }; t < n; ++t)
        for (size_t d { 0 }; d < dim; ++d)
            ary_col1[t][d] = vec_col1[t][d];

    df2.load_column<vec_col_t>("VEC OBSV", std::move(vec_col1),
                               nan_policy::dont_pad_with_nans);
    df2.load_column<ary_col_t>("ARY OBSV", std::move(ary_col1),
                               nan_policy::dont_pad_with_nans);

    // No seasons
    //
    HWESForecastVisitor<vec_col_t, std::string> vec_hwes1 { 5, 0, 0.3, 0.1 };
    HWESForecastVisitor<ary_col_t, std::string> ary_hwes1 { 5, 0, 0.3, 0.1 };

    df2.single_act_visit<vec_col_t>("VEC OBSV", vec_hwes1);
    df2.single_act_visit<ary_col_t>("ARY OBSV", ary_hwes1);

    assert(vec_hwes1.get_result().size() == 5);
    for (const auto &vec : vec_hwes1.get_result())
        assert(vec.size() == dim);
    assert(ary_hwes1.get_result().size() == 5);
    for (const auto &ary : ary_hwes1.get_result())
        assert(ary.size() == dim);

    // dim 0 is trending up — each forecast step should be increasing
    //
    for (std::size_t i { 1 }; i < vec_hwes1.get_result().size(); ++i)
        assert(vec_hwes1.get_result()[i][0] > vec_hwes1.get_result()[i-1][0]);
    // dim 1 is trending down — each step should be decreasing
    //
    for (std::size_t i { 1 }; i < ary_hwes1.get_result().size(); ++i)
        assert(ary_hwes1.get_result()[i][1] < ary_hwes1.get_result()[i-1][1]);

    // With seasons 12 periods
    //
    HWESForecastVisitor<vec_col_t, std::string> vec_hwes2 {
        6, 12, 0.3, 0.1, 0.2, decompose_type::additive
    };

    df2.single_act_visit<vec_col_t>("VEC OBSV", vec_hwes2);
    assert(vec_hwes2.get_result().size() == 6);
    assert(vec_hwes2.get_fitted().size() == n);
    assert(vec_hwes2.get_seasonal_factors().size() == pattern.size());
    for (const auto &vec : vec_hwes2.get_result())
        assert(vec.size() == dim);
    assert(std::abs(vec_hwes2.get_result()[0][0] - 45.1255) < 0.0001);
    assert(std::abs(vec_hwes2.get_result()[2][2] - 52.0) < 0.0001);
    assert(std::abs(vec_hwes2.get_result()[4][1] - 59.49) < 0.0001);
    assert(std::abs(vec_hwes2.get_result()[5][0] - 53.3878) < 0.0001);
}

// ----------------------------------------------------------------------------

static void test_LSTMForecastVisitor()  {

    std::cout << "\nTesting LSTMForecastVisitor{ } ..." << std::endl;

    std::vector<unsigned long>  idxvec = {
        1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13
    };
    std::vector<double>         col1 = {
        266.0, 145.9, 183.1, 119.3, 180.3, 168.5, 231.8, 224.5, 192.8, 122.9,
        336.5, 185.9, 194.3
    };
    std::vector<double>         oscil = {
        1.5, 1.8, 1.62, 1.78, 1.5, 1.68, 1.6, 1.8, 1.71, 1.9, 1.78, 1.84, 1.69
    };
    std::vector<double>         constant = {
        10.56, 10.56, 10.56, 10.56, 10.56, 10.56, 10.56, 10.56, 10.56, 10.56,
        10.56, 10.56, 10.56
    };
    std::vector<double>         increasing = {
        10.56, 10.68, 10.78, 10.90, 11.01, 11.45, 11.99, 12.01, 12.21, 12.35,
        12.67, 13.89, 14.01
    };
    std::vector<double>         decreasing = {
        10.56, 10.30, 10.12, 10.01, 9.80, 9.74, 9.41, 9.03, 9.0, 8.20,
        8.01, 7.9, 7.55
    };
    ULDataFrame                 df;

    df.load_data(std::move(idxvec),
                 std::make_pair("col1", col1),
                 std::make_pair("oscil", oscil),
                 std::make_pair("constant", constant),
                 std::make_pair("increasing", increasing),
                 std::make_pair("decreasing", decreasing));

    // The network is trained with plain SGD, so it needs a reasonable
    // learning rate and enough steps (the series are very short). With a tiny
    // learning rate it never leaves its initial state and every forecast
    // collapses to the mean of the series.
    //
    lstm_v<double>  lstm { 16, 4, 1, 300, 0.05, 3, 123 };

    df.single_act_visit<double>("col1", lstm);

    const auto  result1 = lstm.get_result();

    // col1 is noise, there is no pattern to find
    //
    assert(result1.size() == 3);
    assert(std::fabs(result1[0] - 126.469) < 0.01);
    assert(std::fabs(result1[1] - 107.351) < 0.01);
    assert(std::fabs(result1[2] - 191.665) < 0.01);
    for (const auto &v : result1)
        assert(std::isfinite(v));

    lstm_v<double>  lstm2 { 16, 4, 1, 300, 0.05, 3, 123 };

    df.single_act_visit<double>("oscil", lstm2);

    const auto  result2 = lstm2.get_result();

    assert(result2.size() == 3);
    assert(std::fabs(result2[0] - 1.72821) < 0.0001);
    assert(std::fabs(result2[1] - 1.72307) < 0.0001);
    assert(std::fabs(result2[2] - 1.72871) < 0.0001);
    for (const auto &v : result2)  // Stays within the range of the data
        assert(v > 1.5 && v < 1.9);

    df.single_act_visit<double>("constant", lstm);

    const auto  result3 = lstm.get_result();

    assert(result3.size() == 3);
    assert(std::fabs(result3[0] - 10.56) < 0.00001);
    assert(std::fabs(result3[1] - 10.56) < 0.00001);
    assert(std::fabs(result3[2] - 10.56) < 0.00001);

    lstm_v<double>  lstm3 { 16, 4, 1, 300, 0.05, 3, 123 };

    df.single_act_visit<double>("increasing", lstm3);

    const auto  result4 = lstm3.get_result();

    // It sees the upward trend: the forecasts are above the mean of the
    // series (11.885), not collapsed to it
    //
    assert(result4.size() == 3);
    assert(std::fabs(result4[0] - 12.7508) < 0.001);
    assert(std::fabs(result4[1] - 12.7395) < 0.001);
    assert(std::fabs(result4[2] - 12.6860) < 0.001);
    for (const auto &v : result4)
        assert(v > 12.0 && v < 15.0);

    df.single_act_visit<double>("decreasing", lstm3);

    const auto  result5 = lstm3.get_result();

    // It sees the downward trend: the forecasts continue below the last
    // value (7.55), and are well below the mean of the series (9.2)
    //
    assert(result5.size() == 3);
    assert(std::fabs(result5[0] - 7.09789) < 0.001);
    assert(std::fabs(result5[1] - 7.02624) < 0.001);
    assert(std::fabs(result5[2] - 6.98429) < 0.001);
    for (const auto &v : result5)
        assert(v > 5.0 && v < 7.55);

    // Now some real data
    //
    StrDataFrame    df2;

    try  {
        df2.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    // It takes too long for a test
    //
    // lstm_v<double>  lstm4 { 16, 4, 1, 500, 0.05, 3, 123 };

    // df2.single_act_visit<double>("IBM_Adj_Close", lstm4);

    // const auto  result6 = lstm4.get_result();

    // assert(result6.size() == 3);
    // assert(std::fabs(result6[0] - 112.799) < 0.001);
    // assert(std::fabs(result6[1] - 114.061) < 0.001);
    // assert(std::fabs(result6[2] - 114.95) < 0.001);

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    // 3-dimensional time-series: 60 time steps, 3 features each
    // Feature 0: price-like (trending upward with noise)
    // Feature 1: volume-like (mean-reverting around 1000)
    // Feature 2: volatility-like (small positive values)
    //
    std::vector<ary_col_t>  ary_col  {
        { 100.0,  980.0, 0.012 }, { 101.2,  995.0, 0.015 },
        { 100.8, 1020.0, 0.011 }, { 102.1, 1005.0, 0.018 },
        { 103.4,  990.0, 0.014 }, { 102.9, 1010.0, 0.013 },
        { 104.2, 1030.0, 0.016 }, { 105.0,  970.0, 0.020 },
        { 104.6,  985.0, 0.017 }, { 106.1, 1015.0, 0.014 },
        { 107.3, 1025.0, 0.013 }, { 106.8,  995.0, 0.019 },
        { 108.0, 1040.0, 0.015 }, { 107.5, 1010.0, 0.012 },
        { 109.2,  980.0, 0.016 }, { 110.0, 1000.0, 0.014 },
        { 109.7, 1020.0, 0.018 }, { 111.1,  975.0, 0.021 },
        { 110.5,  990.0, 0.017 }, { 112.0, 1035.0, 0.013 },
        { 111.8, 1015.0, 0.015 }, { 113.2,  985.0, 0.019 },
        { 112.9, 1005.0, 0.016 }, { 114.0, 1025.0, 0.014 },
        { 113.5,  995.0, 0.018 }, { 115.1,  970.0, 0.022 },
        { 114.8, 1010.0, 0.015 }, { 116.0,  980.0, 0.017 },
        { 115.6, 1030.0, 0.013 }, { 117.2, 1000.0, 0.016 },
        { 116.9, 1020.0, 0.019 }, { 118.0,  990.0, 0.014 },
        { 117.5, 1040.0, 0.012 }, { 119.1,  975.0, 0.020 },
        { 118.8, 1005.0, 0.018 }, { 120.0,  995.0, 0.015 },
        { 119.7, 1025.0, 0.017 }, { 121.2,  985.0, 0.021 },
        { 120.9, 1015.0, 0.013 }, { 122.0,  970.0, 0.016 },
        { 121.6, 1000.0, 0.019 }, { 123.1,  990.0, 0.014 },
        { 122.8, 1030.0, 0.018 }, { 124.0, 1010.0, 0.015 },
        { 123.5,  980.0, 0.017 }, { 125.2, 1020.0, 0.012 },
        { 124.9,  995.0, 0.020 }, { 126.0,  975.0, 0.016 },
        { 125.6, 1005.0, 0.019 }, { 127.1, 1035.0, 0.014 },
        { 126.8,  985.0, 0.018 }, { 128.0, 1015.0, 0.015 },
        { 127.5,  990.0, 0.021 }, { 129.2, 1000.0, 0.013 },
        { 128.9, 1025.0, 0.017 }, { 130.0,  970.0, 0.016 },
        { 129.7,  980.0, 0.020 }, { 131.1, 1010.0, 0.014 },
        { 130.8, 1030.0, 0.018 }, { 132.0,  995.0, 0.015 },
    };
    std::vector<vec_col_t>  vec_col  {
        { 100.0,  980.0, 0.012 }, { 101.2,  995.0, 0.015 },
        { 100.8, 1020.0, 0.011 }, { 102.1, 1005.0, 0.018 },
        { 103.4,  990.0, 0.014 }, { 102.9, 1010.0, 0.013 },
        { 104.2, 1030.0, 0.016 }, { 105.0,  970.0, 0.020 },
        { 104.6,  985.0, 0.017 }, { 106.1, 1015.0, 0.014 },
        { 107.3, 1025.0, 0.013 }, { 106.8,  995.0, 0.019 },
        { 108.0, 1040.0, 0.015 }, { 107.5, 1010.0, 0.012 },
        { 109.2,  980.0, 0.016 }, { 110.0, 1000.0, 0.014 },
        { 109.7, 1020.0, 0.018 }, { 111.1,  975.0, 0.021 },
        { 110.5,  990.0, 0.017 }, { 112.0, 1035.0, 0.013 },
        { 111.8, 1015.0, 0.015 }, { 113.2,  985.0, 0.019 },
        { 112.9, 1005.0, 0.016 }, { 114.0, 1025.0, 0.014 },
        { 113.5,  995.0, 0.018 }, { 115.1,  970.0, 0.022 },
        { 114.8, 1010.0, 0.015 }, { 116.0,  980.0, 0.017 },
        { 115.6, 1030.0, 0.013 }, { 117.2, 1000.0, 0.016 },
        { 116.9, 1020.0, 0.019 }, { 118.0,  990.0, 0.014 },
        { 117.5, 1040.0, 0.012 }, { 119.1,  975.0, 0.020 },
        { 118.8, 1005.0, 0.018 }, { 120.0,  995.0, 0.015 },
        { 119.7, 1025.0, 0.017 }, { 121.2,  985.0, 0.021 },
        { 120.9, 1015.0, 0.013 }, { 122.0,  970.0, 0.016 },
        { 121.6, 1000.0, 0.019 }, { 123.1,  990.0, 0.014 },
        { 122.8, 1030.0, 0.018 }, { 124.0, 1010.0, 0.015 },
        { 123.5,  980.0, 0.017 }, { 125.2, 1020.0, 0.012 },
        { 124.9,  995.0, 0.020 }, { 126.0,  975.0, 0.016 },
        { 125.6, 1005.0, 0.019 }, { 127.1, 1035.0, 0.014 },
        { 126.8,  985.0, 0.018 }, { 128.0, 1015.0, 0.015 },
        { 127.5,  990.0, 0.021 }, { 129.2, 1000.0, 0.013 },
        { 128.9, 1025.0, 0.017 }, { 130.0,  970.0, 0.016 },
        { 129.7,  980.0, 0.020 }, { 131.1, 1010.0, 0.014 },
        { 130.8, 1030.0, 0.018 }, { 132.0,  995.0, 0.015 },
    };

    df2.load_column<ary_col_t>("ARY COL", std::move(ary_col),
                               nan_policy::dont_pad_with_nans);
    df2.load_column<vec_col_t>("VEC COL", std::move(vec_col),
                               nan_policy::dont_pad_with_nans);

    lstm_v<ary_col_t, std::string>  ary_lstm { 16, 10, 1, 100, 0.05, 4, 42 };
    lstm_v<vec_col_t, std::string>  vec_lstm { 16, 10, 1, 100, 0.05, 4, 42 };

    df2.single_act_visit<ary_col_t>("ARY COL", ary_lstm);
    df2.single_act_visit<vec_col_t>("VEC COL", vec_lstm);

    assert(ary_lstm.get_result().size() == 4);
    for (const auto &ary : ary_lstm.get_result())
        assert(ary.size() == dim);
    assert(vec_lstm.get_result().size() == 4);
    for (const auto &vec : vec_lstm.get_result())
        assert(vec.size() == dim);

    // Feature 0 trends upward and ends at 132.0, feature 1 stays around 1000
    // and feature 2 stays between 0.011 and 0.022. The forecasts must follow.
    //
    for (const auto &ary : ary_lstm.get_result())  {
        assert(std::fabs(ary[0] - 132.0) < 5.0);
        assert(ary[1] > 970.0 && ary[1] < 1040.0);
        assert(ary[2] > 0.011 && ary[2] < 0.022);
    }

    assert(std::abs(ary_lstm.get_result()[0][0] - 131.619) < 0.01);
    assert(std::abs(ary_lstm.get_result()[0][1] - 1000.47) < 0.01);
    assert(std::abs(ary_lstm.get_result()[2][1] - 1001.50) < 0.01);
    assert(std::abs(ary_lstm.get_result()[3][2] - 0.0150194) < 0.000001);
    assert(std::abs(vec_lstm.get_result()[0][0] - 131.619) < 0.01);
    assert(std::abs(vec_lstm.get_result()[0][1] - 1000.47) < 0.01);
    assert(std::abs(vec_lstm.get_result()[2][1] - 1001.50) < 0.01);
    assert(std::abs(vec_lstm.get_result()[3][2] - 0.0150194) < 0.000001);
}

// ----------------------------------------------------------------------------

static void test_kshape_groups()  {

    std::cout << "\nTesting kshape_groups( ) ..." << std::endl;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    const std::size_t   data_s = df.get_index().size();

    // Cluster 1: Sine wave pattern
    //
    for (std::size_t i = 0; i < 5; ++i)  {
        std::vector<double> series(data_s);
        const std::string   col_name { "Sine Wave " };

        for (std::size_t j = 0; j < data_s; ++j)
            series[j] =
                std::sin(2 * M_PI * j / 25.0) + (std::rand() % 100) / 500.0;

        df.load_column((col_name + std::to_string(i)).c_str(),
                       std::move(series),
                       nan_policy::dont_pad_with_nans);
    }

    // Cluster 2: Exponential growth pattern
    //
    for (std::size_t i = 0; i < 5; ++i)  {
        std::vector<double> series(data_s);
        const std::string   col_name { "Exponential Inc " };

        for (std::size_t j = 0; j < data_s; ++j)
            series[j] =
                std::exp(j / 25.0) - 1.0 + (std::rand() % 100) / 500.0;

        df.load_column((col_name + std::to_string(i)).c_str(),
                       std::move(series),
                       nan_policy::dont_pad_with_nans);
    }

    // Cluster 3: Linear increasing pattern
    //
    for (std::size_t i = 0; i < 5; ++i) {
        std::vector<double> series(data_s);
        const std::string   col_name { "Linear Inc " };

        for (std::size_t j = 0; j < data_s; ++j)
            series[j] = j / 25.0 + (std::rand() % 100) / 500.0;

        df.load_column((col_name + std::to_string(i)).c_str(),
                       std::move(series),
                       nan_policy::dont_pad_with_nans);
    }

    const auto result =
        df.kshape_groups<double>(
            { "IBM_Open", "IBM_High", "IBM_Low", "IBM_Close",
              "Sine Wave 0", "Sine Wave 1", "Sine Wave 2", "Sine Wave 3",
              "Sine Wave 4",
              "Exponential Inc 0", "Exponential Inc 1", "Exponential Inc 2",
              "Exponential Inc 3", "Exponential Inc 4",
              "Linear Inc 0", "Linear Inc 1", "Linear Inc 2", "Linear Inc 3",
              "Linear Inc 4" },
            4L,
            { .seed = 123 });

    // The order of the groups depends on the random initialization
    //
    using groups_t = std::vector<std::vector<std::string>>;

    auto    sorted = [](groups_t groups) -> groups_t  {
        std::sort(groups.begin(), groups.end());
        return (groups);
    };

    assert((sorted(result) == groups_t {
        { "Exponential Inc 0", "Exponential Inc 1", "Exponential Inc 2",
          "Exponential Inc 3", "Exponential Inc 4" },
        { "IBM_Open", "IBM_High", "IBM_Low", "IBM_Close" },
        { "Linear Inc 0", "Linear Inc 1", "Linear Inc 2", "Linear Inc 3",
          "Linear Inc 4" },
        { "Sine Wave 0", "Sine Wave 1", "Sine Wave 2", "Sine Wave 3",
          "Sine Wave 4" }
    }));

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    // Dataset 1 — Two clearly separated clusters (sine vs. linear ramp)
    //
    // Cluster A — sinusoidal pattern across all dims
    //
    std::vector<ary_col_t>  ary_sin_col1  {
        { 0.0, 0.0, 0.0 }, { 0.71, 0.50, 0.35 }, { 1.0, 0.87, 0.64 },
        { 0.71, 0.97, 0.87 }, { 0.0, 0.87, 1.0 }, { -0.71, 0.50, 0.97 },
        { -1.0, 0.0, 0.87 }, { -0.71, -0.50, 0.64 }
    };
    std::vector<ary_col_t>  ary_sin_col2  {
        { 0.05, -0.03, 0.02 }, { 0.68, 0.52, 0.37 }, { 0.97, 0.85, 0.61 },
        { 0.74, 0.99, 0.90 }, { 0.03, 0.85, 0.98 }, { -0.69, 0.53, 0.99 },
        { -0.98, 0.02, 0.85 }, { -0.73, -0.48, 0.62 }
    };
    std::vector<ary_col_t>  ary_sin_col3  {
        { -0.02, 0.01, 0.03 }, { 0.73, 0.48, 0.33 }, { 1.02, 0.89, 0.67 },
        { 0.69, 0.95, 0.85 }, { -0.02, 0.90, 1.02 }, { -0.74, 0.48, 0.95 },
        { -1.02, -0.02, 0.89 }, { -0.69, -0.52, 0.66 }
    };

    std::vector<vec_col_t>  vec_sin_col1  {
        { 0.0, 0.0, 0.0 }, { 0.71, 0.50, 0.35 }, { 1.0, 0.87, 0.64 },
        { 0.71, 0.97, 0.87 }, { 0.0, 0.87, 1.0 }, { -0.71, 0.50, 0.97 },
        { -1.0, 0.0, 0.87 }, { -0.71, -0.50, 0.64 }
    };
    std::vector<vec_col_t>  vec_sin_col2  {
        { 0.05, -0.03, 0.02 }, { 0.68, 0.52, 0.37 }, { 0.97, 0.85, 0.61 },
        { 0.74, 0.99, 0.90 }, { 0.03, 0.85, 0.98 }, { -0.69, 0.53, 0.99 },
        { -0.98, 0.02, 0.85 }, { -0.73, -0.48, 0.62 }
    };
    std::vector<vec_col_t>  vec_sin_col3  {
        { -0.02, 0.01, 0.03 }, { 0.73, 0.48, 0.33 }, { 1.02, 0.89, 0.67 },
        { 0.69, 0.95, 0.85 }, { -0.02, 0.90, 1.02 }, { -0.74, 0.48, 0.95 },
        { -1.02, -0.02, 0.89 }, { -0.69, -0.52, 0.66 }
    };

    df.load_column<ary_col_t>("ARY sin COL 1", std::move(ary_sin_col1),
                              nan_policy::dont_pad_with_nans);
    df.load_column<ary_col_t>("ARY sin COL 2", std::move(ary_sin_col2),
                              nan_policy::dont_pad_with_nans);
    df.load_column<ary_col_t>("ARY sin COL 3", std::move(ary_sin_col3),
                              nan_policy::dont_pad_with_nans);

    df.load_column<vec_col_t>("VEC sin COL 1", std::move(vec_sin_col1),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC sin COL 2", std::move(vec_sin_col2),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC sin COL 3", std::move(vec_sin_col3),
                              nan_policy::dont_pad_with_nans);

    // Cluster B — linear ramp pattern across all dims
    //
    std::vector<ary_col_t>  ary_lin_col1  {
        { -1.0, -0.8, -0.5 }, { -0.71, -0.57, -0.36 }, { -0.43, -0.34, -0.21 },
        { -0.14, -0.11, -0.07 }, { 0.14, 0.11, 0.07 }, { 0.43, 0.34, 0.21 },
        { 0.71, 0.57, 0.36 }, { 1.0, 0.8, 0.5 }
    };
    std::vector<ary_col_t>  ary_lin_col2  {
        { -0.98, -0.82, -0.52 }, { -0.73, -0.55, -0.34 },
        { -0.41, -0.36, -0.23 }, { -0.16, -0.09, -0.05 }, { 0.12, 0.13, 0.09 },
        { 0.45, 0.32, 0.19 }, { 0.69, 0.59, 0.38 }, { 1.02, 0.78, 0.48 }
    };
    std::vector<ary_col_t>  ary_lin_col3  {
        { -1.02, -0.78, -0.48 }, { -0.69, -0.59, -0.38 },
        { -0.45, -0.32, -0.19 }, { -0.12, -0.13, -0.09 }, { 0.16, 0.09, 0.05 },
        { 0.41, 0.36, 0.23 }, { 0.73, 0.55, 0.34 }, { 0.98, 0.82, 0.52 }
    };

    std::vector<vec_col_t>  vec_lin_col1  {
        { -1.0, -0.8, -0.5 }, { -0.71, -0.57, -0.36 }, { -0.43, -0.34, -0.21 },
        { -0.14, -0.11, -0.07 }, { 0.14, 0.11, 0.07 }, { 0.43, 0.34, 0.21 },
        { 0.71, 0.57, 0.36 }, { 1.0, 0.8, 0.5 }
    };
    std::vector<vec_col_t>  vec_lin_col2  {
        { -0.98, -0.82, -0.52 }, { -0.73, -0.55, -0.34 },
        { -0.41, -0.36, -0.23 }, { -0.16, -0.09, -0.05 }, { 0.12, 0.13, 0.09 },
        { 0.45, 0.32, 0.19 }, { 0.69, 0.59, 0.38 }, { 1.02, 0.78, 0.48 }
    };
    std::vector<vec_col_t>  vec_lin_col3  {
        { -1.02, -0.78, -0.48 }, { -0.69, -0.59, -0.38 },
        { -0.45, -0.32, -0.19 }, { -0.12, -0.13, -0.09 }, { 0.16, 0.09, 0.05 },
        { 0.41, 0.36, 0.23 }, { 0.73, 0.55, 0.34 }, { 0.98, 0.82, 0.52 }
    };

    df.load_column<ary_col_t>("ARY lin COL 1", std::move(ary_lin_col1),
                              nan_policy::dont_pad_with_nans);
    df.load_column<ary_col_t>("ARY lin COL 2", std::move(ary_lin_col2),
                              nan_policy::dont_pad_with_nans);
    df.load_column<ary_col_t>("ARY lin COL 3", std::move(ary_lin_col3),
                              nan_policy::dont_pad_with_nans);

    df.load_column<vec_col_t>("VEC lin COL 1", std::move(vec_lin_col1),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC lin COL 2", std::move(vec_lin_col2),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC lin COL 3", std::move(vec_lin_col3),
                              nan_policy::dont_pad_with_nans);

    const auto  ary_res1 =
        df.kshape_groups<ary_col_t>(
            { "ARY sin COL 1", "ARY sin COL 2", "ARY sin COL 3",
              "ARY lin COL 1", "ARY lin COL 2", "ARY lin COL 3" },
            2L,
            { .seed = 123 });
    const auto  vec_res1 =
        df.kshape_groups<vec_col_t>(
            { "VEC sin COL 1", "VEC sin COL 2", "VEC sin COL 3",
              "VEC lin COL 1", "VEC lin COL 2", "VEC lin COL 3" },
            2L,
            { .seed = 123 });

    assert((sorted(ary_res1) == groups_t {
        { "ARY lin COL 1", "ARY lin COL 2", "ARY lin COL 3" },
        { "ARY sin COL 1", "ARY sin COL 2", "ARY sin COL 3" }
    }));
    assert((sorted(vec_res1) == groups_t {
        { "VEC lin COL 1", "VEC lin COL 2", "VEC lin COL 3" },
        { "VEC sin COL 1", "VEC sin COL 2", "VEC sin COL 3" }
    }));

    // Dataset 2 — Shifted copies (tests the lag/alignment path)
    //
    // Columns 0–2 are the same shape, each shifted by 1 timestep.
    // The algorithm should still cluster them together since SBD is
    // shift-invariant.
    //
    std::vector<ary_col_t>  ary_base  {
        { 0.0, 0.0, 0.0 }, { 0.5, 0.3, 0.1 }, { 1.0, 0.8, 0.5 },
        { 0.8, 1.0, 0.9 }, { 0.3, 0.7, 1.0 }, { -0.2, 0.2, 0.8 },
        { -0.7, -0.3, 0.4 }, { -1.0, -0.8, 0.0 }
    };
    std::vector<ary_col_t>  ary_shift_0 = ary_base;
    std::vector<ary_col_t>  ary_shift_1  {
        { 0.0, 0.0, 0.0 }, { 0.0, 0.0, 0.0 }, { 0.5, 0.3, 0.1 },
        { 1.0, 0.8, 0.5 }, { 0.8, 1.0, 0.9 }, { 0.3, 0.7, 1.0 },
        { -0.2, 0.2, 0.8 }, { -0.7, -0.3, 0.4 }
    };
    std::vector<ary_col_t>  ary_shift_2  {
        { 0.0, 0.0, 0.0 }, { 0.0, 0.0, 0.0 }, { 0.0, 0.0, 0.0 },
        { 0.5, 0.3, 0.1 }, { 1.0, 0.8, 0.5 }, { 0.8, 1.0, 0.9 },
        { 0.3, 0.7, 1.0 }, { -0.2, 0.2, 0.8 }
    };

    df.load_column<ary_col_t>("ARY BASE", std::move(ary_base),
                              nan_policy::dont_pad_with_nans);
    df.load_column<ary_col_t>("ARY SHIFT 0", std::move(ary_shift_0),
                              nan_policy::dont_pad_with_nans);
    df.load_column<ary_col_t>("ARY SHIFT 1", std::move(ary_shift_1),
                              nan_policy::dont_pad_with_nans);
    df.load_column<ary_col_t>("ARY SHIFT 2", std::move(ary_shift_2),
                              nan_policy::dont_pad_with_nans);

    // Cluster B — zigzag series, clearly a different shape
    //
    // Note that a nearly constant series would not do here. After z-score
    // normalization it is just its noise, which has no particular shape
    //
    std::vector<ary_col_t>  ary_zig_0  {
        { 0.50, 0.50, 0.50 }, { -0.50, -0.50, -0.50 }, { 0.50, 0.50, 0.50 },
        { -0.50, -0.50, -0.50 }, { 0.50, 0.50, 0.50 }, { -0.50, -0.50, -0.50 },
        { 0.50, 0.50, 0.50 }, { -0.50, -0.50, -0.50 }
    };
    std::vector<ary_col_t>  ary_zig_1  {
        { 0.48, 0.48, 0.48 }, { -0.52, -0.52, -0.52 }, { 0.48, 0.48, 0.48 },
        { -0.52, -0.52, -0.52 }, { 0.48, 0.48, 0.48 }, { -0.52, -0.52, -0.52 },
        { 0.48, 0.48, 0.48 }, { -0.52, -0.52, -0.52 }
    };
    std::vector<ary_col_t>  ary_zig_2  {
        { 0.53, 0.53, 0.53 }, { -0.47, -0.47, -0.47 }, { 0.53, 0.53, 0.53 },
        { -0.47, -0.47, -0.47 }, { 0.53, 0.53, 0.53 }, { -0.47, -0.47, -0.47 },
        { 0.53, 0.53, 0.53 }, { -0.47, -0.47, -0.47 }
    };

    df.load_column<ary_col_t>("ARY ZIG 0", std::move(ary_zig_0),
                              nan_policy::dont_pad_with_nans);
    df.load_column<ary_col_t>("ARY ZIG 1", std::move(ary_zig_1),
                              nan_policy::dont_pad_with_nans);
    df.load_column<ary_col_t>("ARY ZIG 2", std::move(ary_zig_2),
                              nan_policy::dont_pad_with_nans);

    const auto  ary_res2 =
        df.kshape_groups<ary_col_t>(
            { "ARY BASE", "ARY SHIFT 0", "ARY SHIFT 1", "ARY SHIFT 2",
              "ARY ZIG 0", "ARY ZIG 1", "ARY ZIG 2" },
            2L,
            { .seed = 123 });

    assert((sorted(ary_res2) == groups_t {
        { "ARY BASE", "ARY SHIFT 0", "ARY SHIFT 1", "ARY SHIFT 2" },
        { "ARY ZIG 0", "ARY ZIG 1", "ARY ZIG 2" }
    }));

    // Dataset 3 — Three clusters, k=3 (stress test)
    //
    // Cluster A — decaying exponential shape
    //
    std::vector<ary_col_t>  ary_de_exp_1  {
        { 1.0, 0.8, 0.6 }, { 0.61, 0.49, 0.37 }, { 0.37, 0.30, 0.22 },
        { 0.22, 0.18, 0.14 }, { 0.14, 0.11, 0.08 }, { 0.08, 0.07, 0.05 },
        { 0.05, 0.04, 0.03 }, { 0.03, 0.02, 0.02 }
    };
    std::vector<ary_col_t>  ary_de_exp_2  {
        { 1.02, 0.78, 0.58 }, { 0.59, 0.51, 0.39 }, { 0.39, 0.28, 0.20 },
        { 0.20, 0.20, 0.16 }, { 0.16, 0.09, 0.06 }, { 0.06, 0.09, 0.07 },
        { 0.07, 0.02, 0.01 }, { 0.01, 0.04, 0.04 }
    };

    df.load_column<ary_col_t>("ARY DE EXP 1", std::move(ary_de_exp_1),
                              nan_policy::dont_pad_with_nans);
    df.load_column<ary_col_t>("ARY DE EXP 2", std::move(ary_de_exp_2),
                              nan_policy::dont_pad_with_nans);

    // Cluster B — step function shape
    //
    std::vector<ary_col_t>  ary_step_1  {
        { -1.0, -1.0, -0.8 }, { -1.0, -1.0, -0.8 }, { -1.0, -1.0, -0.8 },
        { -1.0, -1.0, -0.8 }, { 1.0, 1.0, 0.8 }, { 1.0, 1.0, 0.8 },
        { 1.0, 1.0, 0.8 }, { 1.0, 1.0, 0.8 }
    };
    std::vector<ary_col_t>  ary_step_2  {
        { -0.98, -1.02, -0.82 }, { -1.02, -0.98, -0.78 },
        { -0.99, -1.01, -0.81 }, { -1.01, -0.99, -0.79 }, { 0.99, 1.01, 0.82 },
        { 1.01, 0.99, 0.78 }, { 0.98, 1.02, 0.81 }, { 1.02, 0.98, 0.79 }
    };

    df.load_column<ary_col_t>("ARY STEP 1", std::move(ary_step_1),
                              nan_policy::dont_pad_with_nans);
    df.load_column<ary_col_t>("ARY STEP 2", std::move(ary_step_2),
                              nan_policy::dont_pad_with_nans);

    // Cluster C — V-shape (decrease then increase)
    //
    std::vector<ary_col_t>  ary_vshape_1  {
        { 1.0, 0.9, 0.7 }, { 0.5, 0.45, 0.35 }, { 0.0, 0.0, 0.0 },
        { -0.5, -0.45,-0.35 }, { -1.0, -0.9, -0.7 }, { -0.5, -0.45, -0.35 },
        { 0.0, 0.0, 0.0 }, { 0.5, 0.45, 0.35 }
    };
    std::vector<ary_col_t>  ary_vshape_2  {
        { 1.02, 0.88, 0.68 }, { 0.48, 0.47, 0.37 }, { 0.02, -0.01, 0.01 },
        { -0.52, -0.43, -0.33 }, { -0.98, -0.92, -0.72 },
        { -0.48, -0.47, -0.37 }, { 0.02, 0.01, -0.01 }, { 0.48, 0.43, 0.33 }
    };

    df.load_column<ary_col_t>("ARY VSHAPE 1", std::move(ary_vshape_1),
                              nan_policy::dont_pad_with_nans);
    df.load_column<ary_col_t>("ARY VSHAPE 2", std::move(ary_vshape_2),
                              nan_policy::dont_pad_with_nans);

    const auto  ary_res3 =
        df.kshape_groups<ary_col_t>(
            { "ARY DE EXP 1", "ARY DE EXP 2", "ARY STEP 1", "ARY STEP 2",
              "ARY VSHAPE 1", "ARY VSHAPE 2" },
            3L,
            { .seed = 123 });

    assert((sorted(ary_res3) == groups_t {
        { "ARY DE EXP 1", "ARY DE EXP 2" },
        { "ARY STEP 1", "ARY STEP 2" },
        { "ARY VSHAPE 1", "ARY VSHAPE 2" }
    }));

    // Shape, not magnitude, decides: scaling and offsetting a column must not
    // change its cluster
    //
    std::vector<std::vector<double>>    waves(6, std::vector<double>(128));

    for (std::size_t i = 0; i < waves.size(); ++i)  {
        const double    scale { i < 2 ? 1000.0 : 1.0 };

        for (std::size_t j = 0; j < 128; ++j)  {
            const double    x { double(j) - 50.0 - double(i) };

            waves[i][j] =
                scale * (i % 2 == 0 ? std::exp(-x * x / 30.0)
                                    : std::sin(x / 3.0) *
                                      std::exp(-x * x / 600.0)) +
                scale * 5.0;
        }
    }

    StdDataFrame<std::string>   wdf;
    std::vector<std::string>    widx(128);

    wdf.load_index(std::move(widx));
    wdf.load_column("pulse big", std::move(waves[0]));
    wdf.load_column("packet big", std::move(waves[1]));
    wdf.load_column("pulse 1", std::move(waves[2]));
    wdf.load_column("packet 1", std::move(waves[3]));
    wdf.load_column("pulse 2", std::move(waves[4]));
    wdf.load_column("packet 2", std::move(waves[5]));

    const auto  wres =
        wdf.kshape_groups<double>(
            { "pulse big", "packet big", "pulse 1", "packet 1",
              "pulse 2", "packet 2" },
            2L,
            { .seed = 123 });

    assert((sorted(wres) == groups_t {
        { "packet big", "packet 1", "packet 2" },
        { "pulse big", "pulse 1", "pulse 2" }
    }));
}

// ----------------------------------------------------------------------------

static void test_count()  {

    std::cout << "\nTesting count( ) ..." << std::endl;

    ULDataFrame df;

    try  {
        df.read("FORD.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    const auto  count1 =
        df.count<double>("FORD_Close",
                         [](const unsigned long &, const double &close)  {
                             return (close > 10.0);
                         });

    assert(count1 == 4900);

    const auto  count2 =
        df.count<double, double, double, long>(
            "FORD_Close", "FORD_Open", "FORD_Low", "FORD_Volume",
            [](const unsigned long &,
               const double &close, const double &open, const double &low,
               const long &volume)  {
                return (close > 10.0 && open > 10.0 && low > 10.0 &&
                        volume > 40'000'000L);
            });

    assert(count2 == 953);
}

// ----------------------------------------------------------------------------

enum class  FordDataTypes : int  {

    invalid = 0,
    grey = 1,
    blue = 2,
    red = 3,
    white = 4,
};

static void test_class_count()  {

    std::cout << "\nTesting class_count( ) ..." << std::endl;

    ULDataFrame df;

    try  {
        df.read("FORD.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    auto    result =
        df.class_count<FordDataTypes, double, double, double, long>(
            "FORD_Close", "FORD_Open", "FORD_Low", "FORD_Volume",
            [](const unsigned long &,
               const double &close, const double &open, const double &low,
               const long &volume) -> FordDataTypes  {

                if (close > 0 && open > 0 && low > 0 && volume > 0)  {
                    if (close < 1.5)  return (FordDataTypes::grey);
                    else if (close < 5.5)  return (FordDataTypes::blue);
                    else if (close < 20.5)  return (FordDataTypes::red);
                    else  return (FordDataTypes::white);
                }
                return (FordDataTypes::invalid);
            });

    assert(result[FordDataTypes::invalid] == 0);
    assert(result[FordDataTypes::grey] == 1232);
    assert(result[FordDataTypes::blue] == 2877);
    assert(result[FordDataTypes::red] == 7279);
    assert(result[FordDataTypes::white] == 877);
    assert((df.get_index().size() == (0 + 1232 + 2877 + 7279 + 877)));
}

// ----------------------------------------------------------------------------

static void test_AnomalyDetectByKNNVisitor()  {

    std::cout << "\nTesting AnomalyDetectByKNNVisitor{ } ..." << std::endl;

    constexpr std::size_t   item_cnt = 1024;
    ULDataFrame             df;

    df.load_index(ULDataFrame::gen_sequence_index(0, item_cnt, 1));

    std::vector<double>   sine_col;

    sine_col.reserve(item_cnt);
    for (std::size_t i = 0; i < item_cnt; ++i)  {
        sine_col.push_back(std::sin(2.0 * M_PI * i / 20.0)); // Base sine wave
        if (i % 31 == 0)  sine_col.back() += 10.0;  // Inject anomalies
    }
    df.load_column("sine col", std::move(sine_col));

    and_knn_v<double>   anomaly1 { 3, 4 };

    df.single_act_visit<double>("sine col", anomaly1);

    const auto  anomalous_indices1 = anomaly1.get_anomalous_indices();

    assert(anomaly1.get_result().size() == 1024);
    assert(anomalous_indices1.size() == 34);
    assert(anomalous_indices1[0] == 0);
    assert(anomalous_indices1[1] == 31);
    assert(anomalous_indices1[2] == 62);
    assert(anomalous_indices1[17] == 527);
    assert(anomalous_indices1[22] == 682);
    assert(anomalous_indices1[32] == 992);
    assert(anomalous_indices1[33] == 1023);

    // Now do the same thing for IBM market data
    //
    StrDataFrame    ibm;

    try  {
        ibm.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
    ibm.get_column<double>("IBM_Adj_Close")[502] = 800.0;
    ibm.get_column<double>("IBM_Adj_Close")[1001] = 900.0;
    ibm.get_column<double>("IBM_Adj_Close")[2002] = 850.0;

    and_knn_v<double, std::string>  anomaly2 {
        3, 4, normalization_type::z_score
    };

    ibm.single_act_visit<double>("IBM_Adj_Close", anomaly2);

    const auto  anomalous_indices2 = anomaly2.get_anomalous_indices(0.9);

    assert(anomalous_indices2.size() == 3);
    assert(anomalous_indices2[0] == 502);
    assert(anomalous_indices2[1] == 1001);
    assert(anomalous_indices2[2] == 2002);

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3 };
    constexpr std::size_t   n { 120 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    std::vector<vec_col_t>  vec_col;

    vec_col.reserve(n);

    // Normal region 1: cluster near (1, 2, 3)
    //
    for (std::size_t i { 0 }; i < 40; ++i)  {
        double  t { i * 0.15 };

        vec_col.push_back({ 1.0 + 0.1 * std::sin(t),
                            2.0 + 0.1 * std::cos(t),
                            3.0 + 0.05 * t });
    }

    // *** Anomaly A: sudden spike on all 3 axes ***
    //
    vec_col.push_back({ 9.5,  -7.0,  15.0 });   // idx 40
    vec_col.push_back({ 10.0, -8.0,  16.0 });   // idx 41
    vec_col.push_back({ 9.8,  -7.5,  15.5 });   // idx 42

    // Normal region 2: cluster near (-1, 0, 1)
    //
    for (std::size_t i { 0 }; i < 35; ++i)  {
        double  t { i * 0.15 };

        vec_col.push_back({ -1.0 + 0.1 * std::sin(t),
                            0.0 + 0.1 * std::cos(t),
                            1.0 + 0.05 * t });
    }

    // *** Anomaly B: one axis goes wild, others stay normal ***
    //
    vec_col.push_back({ -1.0,  0.0,  50.0 });   // idx 78 — z-axis outlier
    vec_col.push_back({ -1.1,  0.1,  52.0 });   // idx 79

    // Normal region 3: cluster near (3, 3, 3)
    //
    for (std::size_t i { 0 }; i < 38; ++i)  {
        double  t { i * 0.15 };

        vec_col.push_back({ 3.0 + 0.1 * std::sin(t),
                            3.0 + 0.1 * std::cos(t),
                            3.0 + 0.05 * t });
    }

    // *** Anomaly C: isolated single point far from everything ***
    //
    vec_col.push_back({ -20.0, 20.0, -20.0 });  // idx 118

    // Final normal cap
    //
    vec_col.push_back({ 3.0, 3.0, 3.0 });

    std::vector<ary_col_t>  ary_col(n);

    // Copy the vector of vectors to vector of arrays
    //
    for (std::size_t i { 0 }; i < vec_col.size(); ++i)  {
        const auto  &vec = vec_col[i];
        ary_col_t   ary;

        for (std::size_t j { 0 }; j < vec.size(); ++j)
            ary[j] = vec[j];
        ary_col[i] = std::move(ary);
    }

    df.load_column<ary_col_t>("ARY COL", std::move(ary_col),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC COL", std::move(vec_col),
                              nan_policy::dont_pad_with_nans);

    and_knn_v<vec_col_t>    vec_knn { 4, 5 };
    and_knn_v<ary_col_t>    ary_knn { 4, 5 };

    df.single_act_visit<vec_col_t>("VEC COL", vec_knn);
    df.single_act_visit<ary_col_t>("ARY COL", ary_knn);

    const auto  &anom_idxs_vec { vec_knn.get_anomalous_indices(0.5) };
    const auto  &anom_idxs_ary { ary_knn.get_anomalous_indices(0.5) };

    // Why didn't all anomalies get caught:
    // 1. Anomaly A (indices 40–42) is a cluster of 3 similar points. When the
    //    tree scores index 41, its nearest neighbors are indices 40 and 42 —
    //    they're close to each other, so the average KNN distance is small.
    //    A cluster of outliers looks locally dense to KNN. This is a known
    //    fundamental limitation of KNN anomaly detection.
    // 2. Anomaly C (index 118) is a single point but near the end of the
    //    series. With window=4, the buckets containing index 118 have very
    //    few neighbors in the tree overall, and the score gets averaged down
    //    by expand_scores_ across the window, diluting the signal.
    // 3. The three normal clusters are far apart from each other — (1,2,3),
    //    (-1,0,1), (3,3,3). This raises the baseline KNN distances for normal
    //    points near cluster boundaries, compressing the relative contrast
    //    with anomalies.
    //
    assert(anom_idxs_vec.size() == 3);
    assert(anom_idxs_ary.size() == 3);
    assert(anom_idxs_vec[0] == 41);
    assert(anom_idxs_vec[1] == 79);
    assert(anom_idxs_vec[2] == 118);
    assert(anom_idxs_ary[0] == 41);
    assert(anom_idxs_ary[1] == 79);
    assert(anom_idxs_ary[2] == 118);
}

// ----------------------------------------------------------------------------

static void test_BIRCHVisitor()  {

    std::cout << "\nTesting BIRCHVisitor{ } ..." << std::endl;

    ULDataFrame df;

    try  {
        df.read("FORD.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    BIRCHVisitor<double>    birch(4, 2.5);

    df.single_act_visit<double>("FORD_Close", birch);

    // The centroids
    //
    assert(birch.get_result().size() == 4);
    assert(std::fabs(birch.get_result()[0] - 3.02152) < 0.00001);
    assert(std::fabs(birch.get_result()[1] - 9.35769) < 0.00001);
    assert(std::fabs(birch.get_result()[2] - 14.2126) < 0.0001);
    assert(std::fabs(birch.get_result()[3] - 28.1059) < 0.0001);

    // const auto  &close = df.get_column<double>("FORD_Close");

    // Print the clusters
    //
    // for (const auto &vec : birch.get_clusters_idxs())  {
    //     for (const auto &idx : vec)
    //         std::cout << close[idx] << ", ";
    //     std::cout << "\n\n\n";
    // }
    // std::cout << std::endl;

    // Now multidimensional data
    //
    RandGenParams<double>   p;

    p.seed = 123;
    p.min_value = -20.0;
    p.max_value = 20.0;

    using col_t = std::array<double, 3>;

    auto    rand_vec =
        gen_uniform_real_dist<double>(df.get_index().size() * 3, p);

    std::vector<col_t>  multi_dimen_col(df.get_index().size());

    for (std::size_t i { 0 }, j { 0 }; j < rand_vec.size(); ++i)  {
        multi_dimen_col[i][0] = rand_vec[j++];
        multi_dimen_col[i][1] = rand_vec[j++];
        multi_dimen_col[i][2] = rand_vec[j++];
    }
    df.load_column<col_t>("multi_dimen_col", std::move(multi_dimen_col));

    BIRCHVisitor<col_t> birch2(4, 2.5);

    // This is the default distance function for multidimensional data.
    // But I am setting it here for testing and illustration.
    //
    birch2.set_dist_func(
        [](const col_t &x, const col_t &y) -> double  {
            double  sum { 0 };

            for (std::size_t i { 0 }; i < x.size(); ++i)  {
                const double    diff { x[i] - y[i] };

                sum += diff * diff;
            }
            return (std::sqrt(sum));
        });
    df.single_act_visit<col_t>("multi_dimen_col", birch2);

    assert(birch2.get_result().size() == 4);
    assert(std::fabs(birch2.get_result()[0][0] - -10.9757) < 0.0001);
    assert(std::fabs(birch2.get_result()[0][1] - -1.08913) < 0.00001);
    assert(std::fabs(birch2.get_result()[0][2] - 9.23815) < 0.00001);

    assert(std::fabs(birch2.get_result()[1][0] - -0.544063) < 0.000001);
    assert(std::fabs(birch2.get_result()[1][1] - 10.899) < 0.001);
    assert(std::fabs(birch2.get_result()[1][2] - -9.79122) < 0.00001);

    assert(std::fabs(birch2.get_result()[2][0] - 0.911082) < 0.000001);
    assert(std::fabs(birch2.get_result()[2][1] - -10.8084) < 0.0001);
    assert(std::fabs(birch2.get_result()[2][2] - -9.55188) < 0.00001);

    assert(std::fabs(birch2.get_result()[3][0] - 10.4331) < 0.0001);
    assert(std::fabs(birch2.get_result()[3][1] - 1.78207) < 0.00001);
    assert(std::fabs(birch2.get_result()[3][2] - 9.60288) < 0.00001);
}

// -----------------------------------------------------------------------------

void test_get_data_by_birch()  {

    std::cout << "\nTesting get_data_by_birch( ) ..." << std::endl;

    ULDataFrame df;

    try  {
        df.read("FORD.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    auto    lbd =
        [](const unsigned long &, const double &) -> bool { return (true); };
    auto    view =
        df.get_view_by_sel<double, decltype(lbd), double, long>
           ("FORD_Open", lbd);

    // I am using both views and dataframes to make sure both work
    //
    auto    views =
        view.get_view_by_birch<double, double, long>("FORD_Close", 4, 2.5);
    auto    dfs =
        df.get_data_by_birch<double, double, long>("FORD_Close", 4, 2.5);

    assert(views.size() == 4);
    assert(dfs.size() == 4);

    assert(views[0].get_index().size() == 4367);
    assert(dfs[0].get_index().size() == 4367);
    assert(views[1].get_index().size() == 4450);
    assert(dfs[1].get_index().size() == 4450);
    assert(views[2].get_index().size() == 2575);
    assert(dfs[2].get_index().size() == 2575);
    assert(views[3].get_index().size() == 873);
    assert(dfs[3].get_index().size() == 873);

    assert(
    (std::fabs(views[0].get_column<double>("FORD_Close")[7] - 2.08) < 0.01));
    assert(
    (std::fabs(dfs[1].get_column<double>("FORD_Open")[15] - 6.91) < 0.01));
    assert(
    (std::fabs(views[2].get_column<double>("FORD_High")[3] - 12.07) < 0.01));
    assert(dfs[2].get_column<long>("FORD_Volume")[0] == 7512900);
    assert(views[3].get_index()[1] == 6507);
}

// ----------------------------------------------------------------------------

void test_md_stats()  {

    std::cout << "\nTesting get_md_stats( ) ..." << std::endl;

    constexpr std::size_t   item_cnt = 1024;
    ULDataFrame             df;

    df.load_index(ULDataFrame::gen_sequence_index(0, item_cnt, 1));

    RandGenParams<double>   p;

    p.seed = 123;
    p.min_value = 0.5;
    p.max_value = 2.0;

    constexpr std::size_t   dim { 3 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    // Generate and load 3 random columns
    //
    auto    rand_vec =
        gen_uniform_real_dist<double>(df.get_index().size() * dim, p);

    std::vector<ary_col_t>  array_col(df.get_index().size());
    std::vector<ary_col_t>  array_col2(df.get_index().size());
    std::vector<vec_col_t>  vector_col(df.get_index().size());

    for (std::size_t i { 0 }, j { 0 }; j < rand_vec.size(); ++i)  {
        vector_col[i].resize(dim);
        for (std::size_t d { 0 }; d < dim; ++d)
            array_col[i][d] = vector_col[i][d] = rand_vec[j++];
    }
    df.load_column<ary_col_t>("array_col", std::move(array_col));
    df.load_column<vec_col_t>("vector_col", std::move(vector_col));

    p.seed = 1024;
    rand_vec = gen_uniform_real_dist<double>(df.get_index().size() * dim, p);
    for (std::size_t i { 0 }, j { 0 }; j < rand_vec.size(); ++i)  {
        for (std::size_t d { 0 }; d < dim; ++d)
            array_col2[i][d] = rand_vec[j++];
    }
    df.load_column<ary_col_t>("array_col2", std::move(array_col2));

    // Mean and Sum
    //
    MeanVisitor<ary_col_t>  ary_mean;
    MeanVisitor<vec_col_t>  vec_mean;

    df.single_act_visit<ary_col_t>("array_col", ary_mean);
    df.visit<vec_col_t>("vector_col", vec_mean);
    assert(std::fabs(ary_mean.get_result()[0] - 1.25062) < 0.00001);
    assert(std::fabs(ary_mean.get_result()[1] - 1.2646) < 0.0001);
    assert(std::fabs(ary_mean.get_result()[2] - 1.24829) < 0.00001);
    assert(std::fabs(vec_mean.get_result()[0] - 1.25062) < 0.00001);
    assert(std::fabs(vec_mean.get_result()[1] - 1.2646) < 0.0001);
    assert(std::fabs(vec_mean.get_result()[2] - 1.24829) < 0.00001);

    // Prod
    //
    ProdVisitor<ary_col_t>  ary_prod;
    ProdVisitor<vec_col_t>  vec_prod;

    df.single_act_visit<ary_col_t>("array_col", ary_prod);
    df.visit<vec_col_t>("vector_col", vec_prod);
    //
    // Numbers will be very large

    // Covariance
    //
    CovVisitor<ary_col_t>   cov;

    df.single_act_visit<ary_col_t, ary_col_t>("array_col", "array_col2", cov);

    const auto  &cov_result { cov.get_result() };
    const auto  &mean1_result { cov.get_mean1() };
    const auto  &mean2_result { cov.get_mean2() };

    assert(cov_result.rows() == dim);
    assert(cov_result.cols() == dim);
    assert(std::fabs(cov_result(0, 0) - 0.00187) < 0.00001);
    assert(std::fabs(cov_result(1, 2) - 0.00420) < 0.00001);
    assert(std::fabs(cov_result(2, 1) - -0.000457) < 0.000001);
    assert(mean1_result.size() == dim);
    assert(std::fabs(mean1_result[1] - 1.2646) < 0.0001);
    assert(std::fabs(mean1_result[2] - 1.24829) < 0.00001);
    assert(mean2_result.size() == dim);
    assert(std::fabs(mean2_result[1] - 1.25428) < 0.00001);
    assert(std::fabs(mean2_result[2] - 1.25122) < 0.00001);

    CovVisitor<vec_col_t>   cov2;

    df.single_act_visit<vec_col_t, vec_col_t>("vector_col", "vector_col", cov2);

    const auto  &cov_result2 { cov2.get_result() };

    assert(cov_result2.rows() == dim);
    assert(cov_result2.cols() == dim);
    assert(std::fabs(cov_result2(0, 0) - 0.188617) < 0.000001);
    assert(std::fabs(cov_result2(1, 2) - 0.004326) < 0.000001);
    assert(std::fabs(cov_result2(2, 1) - 0.004326) < 0.000001);

    // Standard Deviation / Variance
    //
    VarVisitor<vec_col_t>   var;
    StdVisitor<ary_col_t>   stdev;

    df.single_act_visit<vec_col_t>("vector_col", var);
    df.single_act_visit<ary_col_t>("array_col", stdev);

    const auto  &var_result = var.get_result();

    assert(var_result.rows() == dim);
    assert(var_result.cols() == dim);
    assert(std::fabs(var_result(0, 0) - 0.188617) < 0.000001);
    assert(std::fabs(var_result(1, 2) - 0.004326) < 0.000001);
    assert(std::fabs(var_result(2, 1) - 0.004326) < 0.000001);

    const auto  &var_mean = var.get_mean();

    assert(var_mean.size() == dim);
    assert(std::fabs(var_mean[1] - 1.2646) < 0.0001);
    assert(std::fabs(var_mean[2] - 1.24829) < 0.00001);

    const auto  &std_result = stdev.get_result();

    assert(std_result.size() == dim);
    assert(std::fabs(std_result[1] - 0.428274) < 0.000001);
    assert(std::fabs(std_result[2] - 0.431151) < 0.000001);

    const auto  &std_mean = stdev.get_mean();

    assert(std_mean.size() == dim);
    assert(std::fabs(std_mean[1] - 1.2646) < 0.0001);
    assert(std::fabs(std_mean[2] - 1.24829) < 0.00001);

    // Pearson Correlation
    //
    CorrVisitor<ary_col_t>  md_corr;

    df.single_act_visit<ary_col_t, ary_col_t>
        ("array_col", "array_col2", md_corr);
    assert(md_corr.get_result().size() == dim);
    assert(md_corr.get_data_mean1().size() == dim);
    assert(md_corr.get_data_mean2().size() == dim);

    assert(std::fabs(md_corr.get_result()[0] - 0.00982) < 0.00001);
    assert(std::fabs(md_corr.get_result()[2] - 0.03198) < 0.00001);

    assert(std::fabs(md_corr.get_data_mean1()[0] - 1.25062) < 0.00001);
    assert(std::fabs(md_corr.get_data_mean1()[2] - 1.24829) < 0.00001);

    assert(std::fabs(md_corr.get_data_mean2()[0] - 1.24407) < 0.00001);
    assert(std::fabs(md_corr.get_data_mean2()[2] - 1.25122) < 0.00001);

    df.single_act_visit<ary_col_t, ary_col_t>
        ("array_col", "array_col", md_corr);
    assert(std::fabs(md_corr.get_result()[0] - 1.0) < 0.00001);
    assert(std::fabs(md_corr.get_result()[2] - 1.0) < 0.00001);

    assert(std::fabs(md_corr.get_data_mean1()[0] - 1.25062) < 0.00001);
    assert(std::fabs(md_corr.get_data_mean1()[2] - 1.24829) < 0.00001);

    assert(std::fabs(md_corr.get_data_mean2()[0] - 1.25062) < 0.00001);
    assert(std::fabs(md_corr.get_data_mean2()[2] - 1.24829) < 0.00001);

    // Cross Correlation
    //
}

// ----------------------------------------------------------------------------

static void test_KrigingVisitor()  {

    std::cout << "\nTesting KrigingVisitor{ } ..." << std::endl;

    ULDataFrame df;

    try  {
        df.read("FORD.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    // Duplicate points
    //
    std::vector<std::array<double, 2>>  coords {
        { 0.0, 0.0 }, { 0.0, 0.0 }, { 5.0, 5.0 }, { 1.0, 1.0 }
    };
    std::vector<double>                 obs { 1.0, 1.2, 4.0, 1.5 };

    df.load_column("COORDS 1", std::move(coords),
                   nan_policy::dont_pad_with_nans);
    df.load_column("OBSERV 1", std::move(obs), nan_policy::dont_pad_with_nans);

    KrigingParams<double>  params;

    params.model = VariogramModel::spherical;
    params.range = 3.0;
    params.ridge = 1e-8;

    KrigingVisitor<2, double>   kv1 { params };

    df.single_act_visit<std::array<double, 2>, double>
        ("COORDS 1", "OBSERV 1", kv1);

    const auto  estimate1 { kv1.predict({ 0.0, 0.0 }) };
    const auto  leave_one_out1 { kv1.loo_cross_validate() };

    assert(std::abs(estimate1.value - 1.1) < 0.001);
    assert(estimate1.variance < 0.00000001);
    assert(leave_one_out1.size() == 4);
    assert(std::abs(leave_one_out1[0] - -0.2) < 0.001);
    assert(std::abs(leave_one_out1[1] - 0.2) < 0.001);
    assert(std::abs(leave_one_out1[3] - -0.549356) < 0.000001);

    // Filtering NaN
    //
    constexpr double   qnan = std::numeric_limits<double>::quiet_NaN();

    std::vector<std::array<double, 2>>  coords2 {
        { 0.0, 0.0 }, { 1.0, 1.0 }, { qnan, 2.0 }, { 3.0, 3.0 }, { 4.0, 4.0 }
    };
    std::vector<double>                 obs2 { 1.0, 2.0, 3.0, qnan, 5.0 };

    df.load_column("COORDS 2", std::move(coords2),
                   nan_policy::dont_pad_with_nans);
    df.load_column("OBSERV 2", std::move(obs2),
                   nan_policy::dont_pad_with_nans);

    KrigingParams<double>   params2;

    params2.model = VariogramModel::exponential;
    params2.range = 2.0;

    KrigingVisitor<2, double>   kv2 { params2 };

    df.single_act_visit<std::array<double, 2>, double>
        ("COORDS 2", "OBSERV 2", kv2);

    const auto  estimate2 { kv2.predict({ 0.0, 0.0 }) };
    const auto  leave_one_out2 { kv2.loo_cross_validate() };

    assert(std::abs(estimate2.value - 1.0) < 0.001);
    assert(estimate2.variance < 0.000000001);
    assert(leave_one_out2.size() == 3);
    assert(std::abs(leave_one_out2[0] - -1.7604) < 0.0001);
    assert(std::abs(leave_one_out2[1] - -0.206722) < 0.000001);
    assert(std::abs(leave_one_out2[2] - 3.44006) < 0.00001);

    // 3D
    //
    std::vector<std::array<double, 3>>  coords3;
    std::vector<double>                 obs3;

    for (int i = 0; i < 30; ++i)  {
        const double    x = (i % 3) * 2.0;
        const double    y = ((i / 3) % 3) * 2.0;
        const double    z = (i / 9) * 2.0;

        coords3.push_back({ x, y, z });
        obs3.push_back(x + 2.0 * y - z);
    }
    df.load_column("COORDS 3", std::move(coords3),
                   nan_policy::dont_pad_with_nans);
    df.load_column("OBSERV 3", std::move(obs3),
                   nan_policy::dont_pad_with_nans);

    KrigingParams<double>   params3;

    params3.model = VariogramModel::matern;
    params3.matern_smoothness = 2.5;
    params3.range = 4.0;

    KrigingVisitor<3, double>   kv3 { params3 };

    df.single_act_visit<std::array<double, 3>, double>
        ("COORDS 3", "OBSERV 3", kv3);

    const auto  estimate3 { kv3.predict({ 1.0, 1.0, 1.0 }) };
    const auto  leave_one_out3 { kv3.loo_cross_validate() };

    assert(std::abs(estimate3.value - 1.60219) < 0.00001);
    assert(std::abs(estimate3.variance - 0.018453) < 0.000001);
    assert(leave_one_out3.size() == 30);
    assert(std::abs(leave_one_out3[0] - -0.276349) < 0.000001);
    assert(std::abs(leave_one_out3[10] - 0.030186) < 0.000001);
    assert(std::abs(leave_one_out3[29] - -0.800075) < 0.000001);

    // Generic Bessel-K path
    //
    std::vector<std::array<double, 1>>  coords4 {
        { 0.0 }, { 1.0 }, { 2.0 }, { 3.0 }, { 4.0 }, { 5.0 }
    };
    std::vector<double>                 obs4 { 0.0, 1.0, 0.5, 1.5, 1.0, 2.0 };

    df.load_column("COORDS 4", std::move(coords4),
                   nan_policy::dont_pad_with_nans);
    df.load_column("OBSERV 4", std::move(obs4),
                   nan_policy::dont_pad_with_nans);
    for (double nu : { 0.7, 1.0, 1.8, 3.3 })  {
        KrigingParams<double>  params;

        params.model = VariogramModel::matern;
        params.matern_smoothness = nu;
        params.range = 2.0;

        KrigingVisitor<1, double>     kv { params };

        df.single_act_visit<std::array<double, 1>, double>
            ("COORDS 4", "OBSERV 4", kv);

        const auto  estimate = kv.predict({ 2.5 });
        const auto  leave_one_out { kv.loo_cross_validate() };

        assert(leave_one_out.size() == 6);
        assert(std::abs(estimate.value - 1.0) < 0.001);
        if (nu == 0.7)  {
            assert(std::abs(estimate.variance - 0.38837) < 0.00001);
            assert(std::abs(leave_one_out[0] - -1.08785) < 0.00001);
            assert(std::abs(leave_one_out[3] - 0.663442) < 0.000001);
            assert(std::abs(leave_one_out[5] - 1.08785) < 0.00001);
        }
        else if (nu == 1.0)  {
            assert(std::abs(estimate.variance - 0.072554) < 0.000001);
            assert(std::abs(leave_one_out[0] - -1.25466) < 0.00001);
            assert(std::abs(leave_one_out[3] - 0.930086) < 0.000001);
            assert(std::abs(leave_one_out[5] - 1.25466) < 0.00001);
        }
        else if (nu == 1.8)  {
            assert(std::abs(estimate.variance - 0.593665) < 0.000001);
            assert(std::abs(leave_one_out[0] - -1.11348) < 0.00001);
            assert(std::abs(leave_one_out[3] - 0.682445) < 0.000001);
            assert(std::abs(leave_one_out[5] - 1.11348) < 0.00001);
        }
        else if (nu == 3.3)  {
            assert(std::abs(estimate.variance - 0.872824) < 0.000001);
            assert(std::abs(leave_one_out[0] - -1.02868) < 0.00001);
            assert(std::abs(leave_one_out[3] - 0.443655) < 0.000001);
            assert(std::abs(leave_one_out[5] - 1.02868) < 0.00001);
        }
    }
}

// -----------------------------------------------------------------------------

static void test_asof_join()  {

    std::cout << "\nTesting asof_join( ) ..." << std::endl;

    using MyDataFrame = StdDataFrame<unsigned long>;

    MyDataFrame lhs, rhs;

    lhs.load_index(std::vector<unsigned long>{ 1, 3, 5, 7, 9 });
    lhs.load_column<double>("price",
                            std::vector<double>{ 1.1, 3.3, 5.5, 7.7, 9.9 });

    rhs.load_index(std::vector<unsigned long>{ 2, 4, 6 });
    rhs.load_column<double>("quote", std::vector<double>{ 20.0, 40.0, 60.0 });

    // Test backward
    //
    {
        const auto  result {
            lhs.asof_join<MyDataFrame, double>(rhs, asof_policy::backward)
        };
        const auto  &ridx { result.get_index() };

        assert(ridx.size() == 5);
        assert(ridx[0] == 1 && ridx[1] == 3 && ridx[2] == 5 &&
               ridx[3] == 7 && ridx[4] == 9);

        // lhs price column should be present unmodified
        //
        const auto  &price { result.get_column<double>("price") };

        assert(price[0] == 1.1 && price[4] == 9.9);

        // rhs quote column: lhs=1 has no rhs before it -> NaN
        //
        const auto  &quote { result.get_column<double>("quote") };

        assert(std::isnan(quote[0]));  // lhs=1: no rhs <= 1
        assert(quote[1] == 20.0);  // lhs=3: rhs=2 -> 20
        assert(quote[2] == 40.0);  // lhs=5: rhs=4 -> 40
        assert(quote[3] == 60.0);  // lhs=7: rhs=6 -> 60
        assert(quote[4] == 60.0);  // lhs=9: rhs=6 -> 60 (last carry)
    }

    // Test foreward
    //
    {
        const auto  result {
            lhs.asof_join<MyDataFrame, double>(rhs, asof_policy::forward)
        };
        const auto  &ridx { result.get_index() };

        assert(ridx.size() == 5);
        assert(ridx[0] == 1 && ridx[1] == 3 && ridx[2] == 5 &&
               ridx[3] == 7 && ridx[4] == 9);

        const auto  &quote { result.get_column<double>("quote") };

        // lhs price column should be present unmodified
        //
        const auto  &price { result.get_column<double>("price") };

        assert(price[0] == 1.1 && price[4] == 9.9);

        assert(quote[0] == 20.0);      // lhs=1: rhs=2 -> 20
        assert(quote[1] == 40.0);      // lhs=3: rhs=4 -> 40
        assert(quote[2] == 60.0);      // lhs=5: rhs=6 -> 60
        assert(std::isnan(quote[3]));  // lhs=7: no rhs >= 7
        assert(std::isnan(quote[4]));  // lhs=9: no rhs >= 9
    }

    // Test nearest
    //
    {
        const auto  result {
            lhs.asof_join<MyDataFrame, double>(rhs, asof_policy::nearest)
        };
        const auto  &ridx { result.get_index() };

        assert(ridx.size() == 5);
        assert(ridx[0] == 1 && ridx[1] == 3 && ridx[2] == 5 &&
               ridx[3] == 7 && ridx[4] == 9);

        const auto  &quote { result.get_column<double>("quote") };

        // lhs price column should be present unmodified
        //
        const auto  &price { result.get_column<double>("price") };

        assert(price[0] == 1.1 && price[4] == 9.9);

        assert(quote[0] == 20.0);  // lhs=1: only forward rhs=2
        assert(quote[1] == 20.0);  // lhs=3: tie → backward -> rhs=2
        assert(quote[2] == 40.0);  // lhs=5: tie → backward -> rhs=4
        assert(quote[3] == 60.0);  // lhs=7: only backward -> rhs=6
        assert(quote[4] == 60.0);  // lhs=9: only backward -> rhs=6
    }

    // Test exact match
    //
    {
        MyDataFrame lhs, rhs;

        lhs.load_index(std::vector<unsigned long>{ 3, 5, 8 });
        lhs.load_column<double>("x", std::vector<double>{ 3.0, 5.0, 8.0 });

        rhs.load_index(std::vector<unsigned long>{ 2, 5, 9 });
        rhs.load_column<double>("y",
                                std::vector<double>{ 200.0, 500.0, 900.0 });

        // Backward
        //
        auto        rb {
            lhs.asof_join<MyDataFrame, double>(rhs, asof_policy::backward)
        };
        const auto  &yb { rb.get_column<double>("y") };

        assert(yb[0] == 200.0);  // lhs=3: rhs=2 (back)
        assert(yb[1] == 500.0);  // lhs=5: exact rhs=5
        assert(yb[2] == 500.0);  // lhs=8: rhs=5 (back, next is 9 which is >8)

        // forward
        //
        auto        rf {
            lhs.asof_join<MyDataFrame, double>(rhs, asof_policy::forward)
        };
        const auto  &yf { rf.get_column<double>("y") };

        assert(yf[0] == 500.0);   // lhs=3: rhs=5 (fwd)
        assert(yf[1] == 500.0);   // lhs=5: exact rhs=5
        assert(yf[2] == 900.0);   // lhs=8: rhs=9 (fwd)
    }

    // Test tolerance
    //
    {
        const unsigned long tol { 1UL };
        const auto          result {
            lhs.asof_join<MyDataFrame, double>(rhs, asof_policy::backward, tol)
        };
        const auto          &ridx { result.get_index() };

        assert(ridx.size() == 5);
        assert(ridx[0] == 1 && ridx[1] == 3 && ridx[2] == 5 &&
               ridx[3] == 7 && ridx[4] == 9);

        // lhs price column should be present unmodified
        //
        const auto  &price { result.get_column<double>("price") };

        assert(price[0] == 1.1 && price[4] == 9.9);

        const auto  &quote { result.get_column<double>("quote") };

        assert(std::isnan(quote[0]));  // lhs=1: no rhs <= 1 -> NaN
        assert(quote[1] == 20.0);      // lhs=3: dist 1 <= tol
        assert(quote[2] == 40.0);      // lhs=5: dist 1 <= tol
        assert(quote[3] == 60.0);      // lhs=7: dist 1 <= tol
        assert(std::isnan(quote[4]));  // lhs=9: dist 3 > tol -> NaN
    }

    // Empty rhs
    //
    {
        MyDataFrame lhs, rhs;

        lhs.load_index(std::vector<unsigned long>{ 1, 2, 3 });
        lhs.load_column<double>("price", std::vector<double>{ 1.0, 2.0, 3.0 });

        rhs.load_index(std::vector<unsigned long>{ });
        rhs.load_column<double>("quote", std::vector<double>{ });

        const auto  result {
            lhs.asof_join<MyDataFrame, double>(rhs, asof_policy::backward)
        };
        const auto  &ridx { result.get_index() };

        assert(ridx.size() == 3);
        assert(ridx[0] == 1 && ridx[1] == 2 && ridx[2] == 3);

        // lhs price column should be present unmodified
        //
        const auto  &price { result.get_column<double>("price") };

        assert(price[0] == 1.0 && price[1] == 2.0 && price[2] == 3.0);

        const auto  &quote { result.get_column<double>("quote") };

        for (const auto &v : quote)
            assert(std::isnan(v));
    }

    // Same column names
    //
    {
        MyDataFrame lhs, rhs;

        lhs.load_index(std::vector<unsigned long>{ 1, 3, 5 });
        lhs.load_column<double>("value",
                                std::vector<double>{ 10.0, 30.0, 50.0 });

        rhs.load_index(std::vector<unsigned long>{ 2, 4 });
        rhs.load_column<double>("value", std::vector<double>{ 20.0, 40.0 });

        const auto  result {
            lhs.asof_join<MyDataFrame, double>(rhs, asof_policy::backward)
        };

        assert(result.has_column("lhs.value"));
        assert(result.has_column("rhs.value"));

        const auto  &lv { result.get_column<double>("lhs.value") };
        const auto  &rv { result.get_column<double>("rhs.value") };

        assert(lv[0] == 10.0 && lv[1] == 30.0 && lv[2] == 50.0);
        assert(std::isnan(rv[0]));  // lhs=1: no rhs <= 1
        assert(rv[1] == 20.0);      // lhs=3: rhs=2
    }

    // Single elements
    //
    {
        {   // Single lhs, single rhs, exact
            MyDataFrame lhs, rhs;

            lhs.load_index(std::vector<unsigned long>{ 5 });
            lhs.load_column<double>("x", std::vector<double>{ 1.0 });
            rhs.load_index(std::vector<unsigned long>{ 5 });
            rhs.load_column<double>("y", std::vector<double>{ 99.0 });

            const auto  r {
                lhs.asof_join<MyDataFrame, double>(rhs, asof_policy::backward)
            };

            assert(r.get_column<double>("y")[0] == 99.0);
        }

        {   // Single lhs, single rhs, lhs before rhs (backward → NaN)
            MyDataFrame lhs, rhs;

            lhs.load_index(std::vector<unsigned long>{ 3 });
            lhs.load_column<double>("x", std::vector<double>{ 1.0 });
            rhs.load_index(std::vector<unsigned long>{ 5 });
            rhs.load_column<double>("y", std::vector<double>{ 99.0 });

            const auto  r {
                lhs.asof_join<MyDataFrame, double>(rhs, asof_policy::backward)
            };

            assert(std::isnan(r.get_column<double>("y")[0]));
        }

        {   // Single lhs, single rhs, lhs before rhs (forward → value)
            MyDataFrame lhs, rhs;

            lhs.load_index(std::vector<unsigned long>{ 3 });
            lhs.load_column<double>("x", std::vector<double>{ 1.0 });
            rhs.load_index(std::vector<unsigned long>{ 5 });
            rhs.load_column<double>("y", std::vector<double>{ 99.0 });

            const auto  r {
                lhs.asof_join<MyDataFrame, double>(rhs, asof_policy::forward)
            };

            assert(r.get_column<double>("y")[0] == 99.0);
        }
    }
}

// -----------------------------------------------------------------------------

static void test_crosstab()  {

    std::cout << "\nTesting crosstab( ) ..." << std::endl;

    using MyDataFrame = StdDataFrame<unsigned long>;

    MyDataFrame df;

    df.load_index(std::vector<unsigned long>{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9 });
    df.load_column<std::string>(
        "dept",
        std::vector<std::string>{ "A","A","A","B","B","B","C","C","C","C" });
    df.load_column<std::string>(
        "grade",
        std::vector<std::string>{ "X","Y","X","Y","X","Y","X","X","Y","Y" });

    // Raw counts
    //
    {
        const auto  result {
            df.crosstab<std::string, std::string>("dept", "grade")
        };

        // result.write<std::ostream, unsigned long>
        //     (std::cout, io_format::pretty_prt);

        const auto  &idx { result.get_index() };

        assert(idx.size() == 3);
        assert(idx[0] == "A" && idx[1] == "B" && idx[2] == "C");

        // Column names must be sorted unique grade values: X, Y
        //
        assert(result.has_column("X"));
        assert(result.has_column("Y"));

        const auto  &X { result.get_column<std::size_t>("X") };
        const auto  &Y { result.get_column<std::size_t>("Y") };

        assert(X[0] == 2 && X[1] == 1 && X[2] == 2);  // dept A,B,C vs X
        assert(Y[0] == 1 && Y[1] == 2 && Y[2] == 2);  // dept A,B,C vs Y
    }

    // Margins
    //
    {
        const auto  result {
            df.crosstab<std::string, std::string>(
                "dept", "grade", true)
        };

        // result.write<std::ostream, unsigned long>
        //     (std::cout, io_format::pretty_prt);

        // 4 rows: A, B, C, ""
        //
        const auto  &idx { result.get_index() };

        assert(idx.size() == 4);
        assert(idx[0] == "A" && idx[1] == "B" && idx[2] == "C" &&
               idx[3].empty());

        // 3 columns: X, Y, All
        //
        assert(result.has_column("X"));
        assert(result.has_column("Y"));
        assert(result.has_column("All"));

        const auto  &X { result.get_column<std::size_t>("X") };
        const auto  &Y { result.get_column<std::size_t>("Y") };
        const auto  &All { result.get_column<std::size_t>("All") };

        // Row totals (All column)
        //
        assert(All[0] == 3);   // A: 2+1
        assert(All[1] == 3);   // B: 1+2
        assert(All[2] == 4);   // C: 2+2
        assert(All[3] == 10);  // grand total

        // Column totals (All row, index 3)
        //
        assert(X[3] == 5);     // 2+1+2
        assert(Y[3] == 5);     // 1+2+2
        assert(All[3] == 10);  // grand total
    }

    // Normalize all
    //
    {
        const auto  result {
            df.crosstab<std::string, std::string>(
                "dept", "grade",
                false,
                crosstab_norm_policy::all)
        };

        // result.write<std::ostream, double>
        //     (std::cout, io_format::pretty_prt, { .precision = 3 });

        const auto  &idx { result.get_index() };

        assert(idx.size() == 3);
        assert(idx[0] == "A" && idx[1] == "B" && idx[2] == "C");

        const auto  &X { result.get_column<double>("X") };
        const auto  &Y { result.get_column<double>("Y") };

        // Grand total = 10
        //
        assert(std::abs(X[0] - 0.2) < 1e-9);  // A/X = 2/10
        assert(std::abs(Y[0] - 0.1) < 1e-9);  // A/Y = 1/10
        assert(std::abs(X[1] - 0.1) < 1e-9);  // B/X = 1/10
        assert(std::abs(Y[1] - 0.2) < 1e-9);  // B/Y = 2/10
        assert(std::abs(X[2] - 0.2) < 1e-9);  // C/X = 2/10
        assert(std::abs(Y[2] - 0.2) < 1e-9);  // C/Y = 2/10

        // All cells must sum to 1.0
        //
        double  total { 0.0 };

        for (std::size_t i { 0 }; i < 3; ++i)
            total += X[i] + Y[i];
        assert(std::abs(total - 1.0) < 1e-9);
    }

    // Normalize row
    //
    {
        const auto  result {
            df.crosstab<std::string, std::string>(
                "dept", "grade",
                false,
                crosstab_norm_policy::row)
        };

        // result.write<std::ostream, double>
        //     (std::cout, io_format::pretty_prt, { .precision = 3 });

        const auto  &idx { result.get_index() };

        assert(idx.size() == 3);
        assert(idx[0] == "A" && idx[1] == "B" && idx[2] == "C");

        const auto  &X { result.get_column<double>("X") };
        const auto  &Y { result.get_column<double>("Y") };

        // Row totals: A=3, B=3, C=4
        //
        assert(X.size() == 3);
        assert(Y.size() == 3);
        assert(std::abs(X[0] - 2.0/3.0) < 1e-9);
        assert(std::abs(Y[0] - 1.0/3.0) < 1e-9);
        assert(std::abs(X[1] - 1.0/3.0) < 1e-9);
        assert(std::abs(Y[1] - 2.0/3.0) < 1e-9);
        assert(std::abs(X[2] - 0.5) < 1e-9);
        assert(std::abs(Y[2] - 0.5) < 1e-9);

        // Each row must sum to 1.0
        //
        for (std::size_t i { 0 }; i < 3; ++i)
            assert(std::abs(X[i] + Y[i] - 1.0) < 1e-9);
    }

    // Normalize column
    //
    {
        const auto  result {
            df.crosstab<std::string, std::string>(
                "dept", "grade",
                false,
                crosstab_norm_policy::column)
        };

        // result.write<std::ostream, double>
        //     (std::cout, io_format::pretty_prt, { .precision = 3 });

        const auto  &idx { result.get_index() };

        assert(idx.size() == 3);
        assert(idx[0] == "A" && idx[1] == "B" && idx[2] == "C");

        const auto  &X { result.get_column<double>("X") };
        const auto  &Y { result.get_column<double>("Y") };

        // Column totals: X=5, Y=5
        //
        assert(std::abs(X[0] - 2.0/5.0) < 1e-9);
        assert(std::abs(Y[0] - 1.0/5.0) < 1e-9);
        assert(std::abs(X[1] - 1.0/5.0) < 1e-9);
        assert(std::abs(Y[1] - 2.0/5.0) < 1e-9);
        assert(std::abs(X[2] - 2.0/5.0) < 1e-9);
        assert(std::abs(Y[2] - 2.0/5.0) < 1e-9);

        // Each column must sum to 1.0
        //
        double  sum_X { 0.0 }, sum_Y { 0.0 };

        for (std::size_t i { 0 }; i < 3; ++i)  {
            sum_X += X[i];
            sum_Y += Y[i];
        }
        assert(std::abs(sum_X - 1.0) < 1e-9);
        assert(std::abs(sum_Y - 1.0) < 1e-9);
    }

    // Row from index column
    //
    {
        MyDataFrame df;

        df.load_index(std::vector<unsigned long>{ 10, 10, 20, 20, 30, 30 });
        df.load_column<std::string>(
            "grade",
            std::vector<std::string>{ "X","Y","X","Y","X","Y" });

        const auto  result {
            df.crosstab<unsigned long, std::string>(
                DF_INDEX_COL_NAME, "grade")
        };

        // result.write<std::ostream, unsigned long>
        //     (std::cout, io_format::pretty_prt);

        const auto &idx = result.get_index();

        assert(idx.size() == 3);
        assert(idx[0] == 10 && idx[1] == 20 && idx[2] == 30);

        const auto  &X { result.get_column<unsigned long>("X") };
        const auto  &Y { result.get_column<unsigned long>("Y") };

        for (std::size_t i { 0 }; i < 3; ++i)  {
            assert(X[i] == 1);
            assert(Y[i] == 1);
        }
    }

    // Column from index column
    //
    {
        MyDataFrame df;

        df.load_index(std::vector<unsigned long>{ 1, 2, 1, 2 });
        df.load_column<std::string>(
            "dept",
            std::vector<std::string>{ "A","A","B","B" });

        const auto  result {
            df.crosstab<std::string, unsigned long>(
                "dept", DF_INDEX_COL_NAME)
        };

        // result.write<std::ostream, unsigned long>
        //     (std::cout, io_format::pretty_prt);

        const auto  &idx { result.get_index() };

        assert(idx.size() == 2);
        assert(idx[0] == "A" && idx[1] == "B");

        // Column names are the stringified index values "1" and "2"
        //
        assert(result.has_column("1"));
        assert(result.has_column("2"));

        const auto  &c1 { result.get_column<unsigned long>("1") };
        const auto  &c2 { result.get_column<unsigned long>("2") };

        assert(c1[0] == 1 && c1[1] == 1);
        assert(c2[0] == 1 && c2[1] == 1);
    }

    // Integer types
    //
    {
        MyDataFrame df;

        df.load_index(std::vector<unsigned long>{ 0,1,2,3,4,5 });
        df.load_column<int>("row_key", std::vector<int>{ 1,1,2,2,3,3 });
        df.load_column<int>("col_key", std::vector<int>{ 10,20,10,20,10,20 });

        const auto  result { df.crosstab<int, int>("row_key", "col_key") };

        // result.write<std::ostream, unsigned long>
        //     (std::cout, io_format::pretty_prt);

        // Index: 1, 2, 3
        //
        const auto  &idx { result.get_index() };

        assert(idx.size() == 3);
        assert(idx[0] == 1 && idx[1] == 2 && idx[2] == 3);

        // Column names: "10", "20"
        //
        assert(result.has_column("10"));
        assert(result.has_column("20"));

        const auto  &c10 { result.get_column<unsigned long>("10") };
        const auto  &c20 { result.get_column<unsigned long>("20") };

        for (std::size_t i { 0 }; i < 3; ++i)  {
            assert(c10[i] == 1);
            assert(c20[i] == 1);
        }
    }

    // Normalize all margins
    //
    {
        const auto  result {
            df.crosstab<std::string, std::string>(
                "dept", "grade",
                true,
                crosstab_norm_policy::all)
        };

        // result.write<std::ostream, double>
        //     (std::cout, io_format::pretty_prt, { .precision = 3 });

        // 4 rows: A, B, C, ""
        //
        const auto  &idx { result.get_index() };

        assert(idx.size() == 4);
        assert(idx[0] == "A" && idx[1] == "B" && idx[2] == "C" &&
               idx[3].empty());

        // Grand total = 10; the "All/All" cell should be 1.0
        //
        const auto  &All { result.get_column<double>("All") };

        assert(All.size() == 4);
        assert(std::abs(All[0] - 0.3) < 1e-9);
        assert(std::abs(All[2] - 0.4) < 1e-9);
        assert(std::abs(All.back() - 1.0) < 1e-9);

        // All row: X_total/grand = 5/10 = 0.5; Y_total/grand = 0.5
        //
        const auto  &X { result.get_column<double>("X") };
        const auto  &Y { result.get_column<double>("Y") };

        assert(X.size() == 4);
        assert(Y.size() == 4);
        assert(std::abs(X[0] - 0.2) < 1e-9);
        assert(std::abs(X[2] - 0.2) < 1e-9);
        assert(std::abs(X.back() - 0.5) < 1e-9);
        assert(std::abs(Y[0] - 0.1) < 1e-9);
        assert(std::abs(Y[2] - 0.2) < 1e-9);
        assert(std::abs(Y.back() - 0.5) < 1e-9);
    }

    // Margins with row and column normalization
    //
    {
        const auto  rres {
            df.crosstab<std::string, std::string>(
                "dept", "grade", true, crosstab_norm_policy::row)
        };
        const auto  &rX { rres.get_column<double>("X") };
        const auto  &rAll { rres.get_column<double>("All") };

        assert(std::abs(rX[0] - 2.0 / 3.0) < 1e-9);
        assert(std::abs(rX[3] - 0.5) < 1e-9);  // col total / grand total
        for (std::size_t i { 0 }; i < 4; ++i)
            assert(std::abs(rAll[i] - 1.0) < 1e-9);

        const auto  cres {
            df.crosstab<std::string, std::string>(
                "dept", "grade", true, crosstab_norm_policy::column)
        };
        const auto  &cX { cres.get_column<double>("X") };
        const auto  &cAll { cres.get_column<double>("All") };

        assert(std::abs(cX[0] - 0.4) < 1e-9);
        assert(std::abs(cX[3] - 1.0) < 1e-9);
        assert(std::abs(cAll[0] - 0.3) < 1e-9);  // row total / grand total
        assert(std::abs(cAll[3] - 1.0) < 1e-9);
    }

    // NaN (empty string) keys are skipped and register no key
    //
    {
        MyDataFrame df;

        df.load_index(std::vector<unsigned long>{ 1, 2, 3, 4, 5, 6 });
        df.load_column<std::string>(
            "r", std::vector<std::string>{ "a", "", "a", "b", "b", "z" });
        df.load_column<std::string>(
            "c", std::vector<std::string>{ "x", "x", "y", "x", "", "" });

        const auto  result {
            df.crosstab<std::string, std::string>("r", "c", true)
        };
        const auto  &idx { result.get_index() };

        // "z" only appears with an empty column key, so it must not show up
        //
        assert(idx.size() == 3);
        assert(idx[0] == "a" && idx[1] == "b" && idx[2].empty());
        assert(result.shape().second == 3);  // x, y, All

        const auto  &x { result.get_column<std::size_t>("x") };
        const auto  &y { result.get_column<std::size_t>("y") };
        const auto  &all { result.get_column<std::size_t>("All") };

        assert(x[0] == 1 && x[1] == 1 && x[2] == 2);
        assert(y[0] == 1 && y[1] == 0 && y[2] == 1);
        assert(all[0] == 2 && all[1] == 1 && all[2] == 3);
    }

    // Unsorted, repeated keys: counts add up and every row is counted once
    //
    {
        MyDataFrame                 df;
        std::vector<unsigned long>  idx;
        std::vector<int>            rk, ck;
        std::size_t                 expected[5][4] {  };

        for (std::size_t i { 0 }; i < 5000; ++i)  {
            idx.push_back(i);
            rk.push_back(int((i * 7919) % 5) + 1);
            ck.push_back(int((i * 104729 + i / 3 + i / 7) % 4) + 1);
            expected[rk.back() - 1][ck.back() - 1] += 1;
        }
        df.load_index(std::move(idx));
        df.load_column<int>("r", std::move(rk));
        df.load_column<int>("c", std::move(ck));

        const auto  result { df.crosstab<int, int>("r", "c", true) };
        std::size_t total { 0 };

        for (int c { 1 }; c <= 4; ++c)  {
            const auto  &col {
                result.get_column<std::size_t>(std::to_string(c).c_str())
            };

            for (std::size_t r { 0 }; r < 5; ++r)  {
                assert(col[r] == expected[r][c - 1]);
                total += col[r];
            }
        }
        assert(total == 5000);
        assert(result.get_column<std::size_t>("All")[5] == 5000);
    }

    // Distinct column values with the same column name must not silently
    // overwrite each other
    //
    {
        MyDataFrame df;

        df.load_index(std::vector<unsigned long>{ 1, 2, 3, 4 });
        df.load_column<std::string>(
            "r", std::vector<std::string>{ "a", "a", "b", "b" });
        df.load_column<double>(
            "c", std::vector<double>{ 1.0000001, 1.0000002,
                                      1.0000001, 1.0000002 });
        df.load_column<std::string>(
            "s", std::vector<std::string>{ "All", "x", "All", "x" });

        bool    thrown { false };

        try  { (void) df.crosstab<std::string, double>("r", "c"); }
        catch (const NotFeasible &)  { thrown = true; }
        assert(thrown);

        thrown = false;
        try  { (void) df.crosstab<std::string, std::string>("r", "s", true); }
        catch (const NotFeasible &)  { thrown = true; }
        assert(thrown);

        // Without margins "All" is an ordinary value
        //
        const auto  result { df.crosstab<std::string, std::string>("r", "s") };

        assert(result.shape().second == 2);
    }
}

// -----------------------------------------------------------------------------

static void test_pivot_table()  {

    std::cout << "\nTesting pivot_table( ) ..." << std::endl;

    using MyDataFrame = StdDataFrame<unsigned long>;

    MyDataFrame df;

    df.load_index(std::vector<unsigned long>{ 0,1,2,3,4,5,6,7 });
    df.load_column<std::string>(
        "dept",
        std::vector<std::string>{ "A","A","A","B","B","B","C","C" });
    df.load_column<std::string>(
        "region",
        std::vector<std::string>{ "X","Y","X","Y","X","X","Y","Y" });
    df.load_column<double>(
        "sales",
        std::vector<double>{ 10,20,30,40,50,60,70,80 });

    // Sum
    //
    {
        const auto  result {
            df.pivot_table<std::string, std::string, double,
                           SumVisitor<double>>(
                "dept", "region", "sales",
                SumVisitor<double>{ })
        };

        // result.write<std::ostream, double>
        //     (std::cout, io_format::pretty_prt, { .precision = 3 });

        // Index: A, B, C  (sorted)
        //
        const auto  &idx { result.get_index() };

        assert(idx.size() == 3);
        assert(idx[0] == "A" && idx[1] == "B" && idx[2] == "C");

        // Columns: X, Y
        //
        assert(result.has_column("X"));
        assert(result.has_column("Y"));

        const auto  &X { result.get_column<double>("X") };
        const auto  &Y { result.get_column<double>("Y") };

        assert(X.size() == 3);
        assert(Y.size() == 3);
        assert(std::abs(X[0] - 40.0) < 1e-9);   // A/X: 10+30
        assert(std::abs(Y[0] - 20.0) < 1e-9);   // A/Y: 20
        assert(std::abs(X[1] - 110.0) < 1e-9);  // B/X: 50+60
        assert(std::abs(Y[1] - 40.0) < 1e-9);   // B/Y: 40
        assert(std::isnan(X[2]));               // C/X: no data → NaN
        assert(std::abs(Y[2] - 150.0) < 1e-9);  // C/Y: 70+80
    }

    // Mean
    //
    {
        const auto  result {
            df.pivot_table<std::string, std::string, double,
                           MeanVisitor<double>>(
                "dept", "region", "sales",
                MeanVisitor<double>{ })
        };

        // result.write<std::ostream, double>
        //     (std::cout, io_format::pretty_prt, { .precision = 3 });

        // Index: A, B, C  (sorted)
        //
        const auto  &idx { result.get_index() };

        assert(idx.size() == 3);
        assert(idx[0] == "A" && idx[1] == "B" && idx[2] == "C");

        // Columns: X, Y
        //
        assert(result.has_column("X"));
        assert(result.has_column("Y"));

        const auto  &X { result.get_column<double>("X") };
        const auto  &Y { result.get_column<double>("Y") };

        assert(X.size() == 3);
        assert(Y.size() == 3);
        assert(std::abs(X[0] - 20.0) < 1e-9);  // A/X: avg(10,30)
        assert(std::abs(Y[0] - 20.0) < 1e-9);  // A/Y: avg(20)
        assert(std::abs(X[1] - 55.0) < 1e-9);  // B/X: avg(50,60)
        assert(std::abs(Y[1] - 40.0) < 1e-9);  // B/Y: avg(40)
        assert(std::isnan(X[2]));              // C/X: no data → NaN
        assert(std::abs(Y[2] - 75.0) < 1e-9);  // C/Y: avg(70,80)
    }

    // Count
    //
    {
        MyDataFrame df;

        df.load_index(std::vector<unsigned long>{ 0,1,2,3,4,5,6,7 });
        df.load_column<std::string>(
           "dept",
           std::vector<std::string>{ "A","A","A","B","B","B","C","C" });
        df.load_column<std::string>(
           "region",
           std::vector<std::string>{ "X","Y","X","Y","X","X","Y","Y" });
        df.load_column<double>(
           "ones",
           std::vector<double>{ 1,1,1,1,1,1,1,1 });

        const auto  result {
            df.pivot_table<std::string, std::string, double,
                           CountVisitor<std::size_t>>(
                "dept", "region", "ones",
                CountVisitor<std::size_t>{ })
        };

        // result.write<std::ostream, double>
        //     (std::cout, io_format::pretty_prt, { .precision = 3 });

        // Index: A, B, C  (sorted)
        //
        const auto  &idx { result.get_index() };

        assert(idx.size() == 3);
        assert(idx[0] == "A" && idx[1] == "B" && idx[2] == "C");

        // Columns: X, Y
        //
        assert(result.has_column("X"));
        assert(result.has_column("Y"));

        const auto  &X { result.get_column<double>("X") };
        const auto  &Y { result.get_column<double>("Y") };

        assert(X.size() == 3);
        assert(Y.size() == 3);

        assert(std::abs(X[0] - 2.0) < 1e-9);  // A/X: 2 rows
        assert(std::abs(Y[0] - 1.0) < 1e-9);  // A/Y: 1 row
        assert(std::abs(X[1] - 2.0) < 1e-9);  // B/X: 2 rows
        assert(std::abs(Y[1] - 1.0) < 1e-9);  // B/Y: 1 row
        assert(X[2] == 0.0);                  // C/X: 0 rows
        assert(std::abs(Y[2] - 2.0) < 1e-9);  // C/Y: 2 rows
    }

    // Max
    //
    {
        const auto  result {
            df.pivot_table<std::string, std::string, double,
                           MaxVisitor<double>>(
                "dept", "region", "sales",
                MaxVisitor<double>{ })
        };

        // result.write<std::ostream, double>
        //     (std::cout, io_format::pretty_prt, { .precision = 3 });

        // Index: A, B, C  (sorted)
        //
        const auto  &idx { result.get_index() };

        assert(idx.size() == 3);
        assert(idx[0] == "A" && idx[1] == "B" && idx[2] == "C");

        // Columns: X, Y
        //
        assert(result.has_column("X"));
        assert(result.has_column("Y"));

        const auto  &X { result.get_column<double>("X") };
        const auto  &Y { result.get_column<double>("Y") };

        assert(X.size() == 3);
        assert(Y.size() == 3);
        assert(std::abs(X[0] - 30.0) < 1e-9);  // A/X: max(10,30)
        assert(std::abs(Y[0] - 20.0) < 1e-9);  // A/Y: max(20)
        assert(std::abs(X[1] - 60.0) < 1e-9);  // B/X: max(50,60)
        assert(std::abs(Y[1] - 40.0) < 1e-9);  // B/Y: max(40)
        assert(std::isnan(X[2]));              // C/X: NaN
        assert(std::abs(Y[2] - 80.0) < 1e-9);  // C/Y: max(70,80)
    }

    // Row from index
    //
    {
        MyDataFrame df;

        df.load_index(std::vector<unsigned long>{ 1, 1, 2, 2 });
        df.load_column<std::string>(
            "region",
            std::vector<std::string>{ "X","Y","X","Y" });
        df.load_column<double>(
            "sales",
            std::vector<double>{ 10, 20, 30, 40 });

        const auto  result {
            df.pivot_table<unsigned long, std::string, double,
                           SumVisitor<double>>(
                DF_INDEX_COL_NAME, "region", "sales",
                SumVisitor<double>{ })
        };

        // result.write<std::ostream, double>
        //     (std::cout, io_format::pretty_prt, { .precision = 3 });

        const auto  &idx { result.get_index() };

        assert(idx.size() == 2);
        assert(idx[0] == 1 && idx[1] == 2);

        const auto  &X { result.get_column<double>("X") };
        const auto  &Y { result.get_column<double>("Y") };

        assert(std::abs(X[0] - 10.0) < 1e-9);
        assert(std::abs(Y[0] - 20.0) < 1e-9);
        assert(std::abs(X[1] - 30.0) < 1e-9);
        assert(std::abs(Y[1] - 40.0) < 1e-9);
    }

    // Column from index
    //
    {
        MyDataFrame df;

        df.load_index(std::vector<unsigned long>{ 1, 2, 1, 2 });
        df.load_column<std::string>(
            "dept",
            std::vector<std::string>{ "A","A","B","B" });
        df.load_column<double>(
            "sales",
            std::vector<double>{ 10, 20, 30, 40 });

        const auto  result {
            df.pivot_table<std::string, unsigned long, double,
                           SumVisitor<double>>(
                "dept", DF_INDEX_COL_NAME, "sales",
                SumVisitor<double>{ })
        };

        // result.write<std::ostream, double>
        //     (std::cout, io_format::pretty_prt, { .precision = 3 });

        const auto  &idx { result.get_index() };

        assert(idx.size() == 2);
        assert(idx[0] == "A" && idx[1] == "B");

        // Column names are stringified index values
        //
        assert(result.has_column("1"));
        assert(result.has_column("2"));

        const auto  &c1 { result.get_column<double>("1") };
        const auto  &c2 { result.get_column<double>("2") };

        assert(std::abs(c1[0] - 10.0) < 1e-9);
        assert(std::abs(c2[0] - 20.0) < 1e-9);
        assert(std::abs(c1[1] - 30.0) < 1e-9);
        assert(std::abs(c2[1] - 40.0) < 1e-9);
    }

    // Integer keys
    //
    {
        MyDataFrame df;

        df.load_index(std::vector<unsigned long>{ 0,1,2,3,4,5 });
        df.load_column<int>("row_key", std::vector<int>{ 1,1,2,2,3,3 });
        df.load_column<int>("col_key", std::vector<int>{ 10,20,10,20,10,20 });
        df.load_column<double>("val",  std::vector<double>{ 1,2,3,4,5,6 });

        const auto  result {
            df.pivot_table<int, int, double, SumVisitor<double>>(
                "row_key", "col_key", "val",
                SumVisitor<double>{ })
        };

        // result.write<std::ostream, double>
        //     (std::cout, io_format::pretty_prt, { .precision = 3 });

        const auto  &idx { result.get_index() };

        assert(idx.size() == 3);
        assert(result.has_column("10") && result.has_column("20"));

        const auto  &c10 { result.get_column<double>("10") };
        const auto  &c20 { result.get_column<double>("20") };

        assert(std::abs(c10[0] - 1.0) < 1e-9);
        assert(std::abs(c20[0] - 2.0) < 1e-9);
        assert(std::abs(c10[1] - 3.0) < 1e-9);
        assert(std::abs(c20[1] - 4.0) < 1e-9);
        assert(std::abs(c10[2] - 5.0) < 1e-9);
        assert(std::abs(c20[2] - 6.0) < 1e-9);
    }

    // Single per cell
    //
    {
        MyDataFrame df;

        df.load_index(std::vector<unsigned long>{ 0,1,2,3 });
        df.load_column<std::string>(
            "r", std::vector<std::string>{ "A","A","B","B" });
        df.load_column<std::string>(
            "c", std::vector<std::string>{ "X","Y","X","Y" });
        df.load_column<double>(
            "v", std::vector<double>{ 1.5, 2.5, 3.5, 4.5 });

        const auto  result {
            df.pivot_table<std::string, std::string, double,
                           MeanVisitor<double>>(
                "r", "c", "v",
                MeanVisitor<double>{ })
        };

        // result.write<std::ostream, double>
        //     (std::cout, io_format::pretty_prt, { .precision = 3 });

        const auto  &X { result.get_column<double>("X") };
        const auto  &Y { result.get_column<double>("Y") };

        // Each cell is just the single value itself
        //
        assert(std::abs(X[0] - 1.5) < 1e-9);
        assert(std::abs(Y[0] - 2.5) < 1e-9);
        assert(std::abs(X[1] - 3.5) < 1e-9);
        assert(std::abs(Y[1] - 4.5) < 1e-9);
    }

    // Sparse cells
    //
    {
        MyDataFrame df;

        df.load_index(std::vector<unsigned long>{ 0,1,2 });
        df.load_column<std::string>(
            "r", std::vector<std::string>{ "A","B","C" });
        df.load_column<std::string>(
            "c", std::vector<std::string>{ "X","Y","Z" });
        df.load_column<double>(
            "v", std::vector<double>{ 10, 20, 30 });

        const auto  result {
            df.pivot_table<std::string, std::string, double,
                           SumVisitor<double>>(
                "r", "c", "v",
                SumVisitor<double>{ })
        };

        // result.write<std::ostream, double>
        //     (std::cout, io_format::pretty_prt, { .precision = 3 });

        const auto  &idx { result.get_index() };

        assert(idx.size() == 3);
        assert(idx[0] == "A" && idx[1] == "B" && idx[2] == "C");

        // 3x3 result, diagonal populated, off-diagonal NaN
        //
        const auto  &X { result.get_column<double>("X") };
        const auto  &Y { result.get_column<double>("Y") };
        const auto  &Z { result.get_column<double>("Z") };

        assert(std::abs(X[0] - 10.0) < 1e-9);
        assert(std::isnan(Y[0]));
        assert(std::isnan(Z[0]));

        assert(std::isnan(X[1]));
        assert(std::abs(Y[1] - 20.0) < 1e-9);
        assert(std::isnan(Z[1]));

        assert(std::isnan(X[2]));
        assert(std::isnan(Y[2]));
    }

    // Elements of a (row, col) group reach the visitor in their original row
    // order. First and Last expose any reordering within a group. Groups
    // here are far bigger than what an insertion sort would hide.
    //
    {
        constexpr std::size_t   n { 5000 };

        std::vector<unsigned long>  idx(n);
        std::vector<int>            rk(n);
        std::vector<int>            ck(n);
        std::vector<double>         val(n);

        for (std::size_t i { 0 }; i < n; ++i)  {
            idx[i] = i;
            rk[i] = int(i * 7 % 3);
            ck[i] = int(i * 5 % 2) + 10;
            val[i] = double(i);
        }

        MyDataFrame df;

        df.load_index(std::move(idx));
        df.load_column<int>("r", std::move(rk));
        df.load_column<int>("c", std::move(ck));
        df.load_column<double>("v", std::move(val));

        double  first_exp[3][2];
        double  last_exp[3][2];
        bool    seen[3][2] { };

        for (std::size_t i { 0 }; i < n; ++i)  {
            const int   r { int(i * 7 % 3) };
            const int   c { int(i * 5 % 2) };

            if (! seen[r][c])  { first_exp[r][c] = double(i); seen[r][c] = true; }
            last_exp[r][c] = double(i);
        }

        const auto  first {
            df.pivot_table<int, int, double, FirstVisitor<double>>(
                "r", "c", "v", FirstVisitor<double>{ })
        };
        const auto  last {
            df.pivot_table<int, int, double, LastVisitor<double>>(
                "r", "c", "v", LastVisitor<double>{ })
        };

        assert(first.get_index().size() == 3);
        for (int c { 0 }; c < 2; ++c)  {
            const std::string   name { std::to_string(c + 10) };
            const auto          &f { first.get_column<double>(name.c_str()) };
            const auto          &l { last.get_column<double>(name.c_str()) };

            for (int r { 0 }; r < 3; ++r)  {
                assert(f[r] == first_exp[r][c]);
                assert(l[r] == last_exp[r][c]);
            }
        }
    }
}

// -----------------------------------------------------------------------------

static void test_JarqueBeraTestVisitor()  {

    std::cout << "\nTesting JarqueBeraTestVisitor{ } ..." << std::endl;

    using MyDataFrame = StdDataFrame<unsigned long>;

    constexpr std::size_t   col_s { 1000 };

    std::vector<unsigned long>  idx(col_s);

    std::iota(idx.begin(), idx.end(), 0UL);

    MyDataFrame df;

    df.load_index(std::move(idx));

    RandGenParams<double>   p;

    p.seed = 123;

    // Normal data
    //
    {
        df.load_column<double>("x", gen_normal_dist<double>(col_s, p));

        jb_test_v<double>   jb;

        df.single_act_visit<double>("x", jb);

        // JB statistic should be modest for a large normal sample
        // (typical range 0–6 for n=1000 normal data)
        //
        assert(std::abs(jb.get_result() - 1.63788) < 1e-5);

        // p-value well above any conventional significance level
        //
        assert(std::abs(jb.get_p_value() - 0.440899) < 1e-6);

        // Skew and excess kurtosis individually small
        //
        assert(std::abs(jb.get_skewness() - -0.090082) < 1e-6);
        assert(std::abs(jb.get_excess_kurtosis() - 0.082764) < 1e-6);
    }

    // Uniform data
    //
    {
        df.load_column<double>("y", gen_uniform_real_dist<double>(col_s, p));

        jb_test_v<double>   jb;

        df.single_act_visit<double>("y", jb);

        assert(std::abs(jb.get_result() - 0.0) < 1e-9);
        assert(std::abs(jb.get_p_value() - 1.0) < 1e-9);
        assert(std::abs(jb.get_skewness() - 0.0) < 1e-9);
        assert(std::abs(jb.get_excess_kurtosis() - 0.0) < 1e-9);
    }

    // Laplace data
    //
    {
        RandGenParams<bool>   p2;

        p2.seed = p.seed;

        const auto          expon { gen_exponential_dist<double>(col_s, p) };
        const auto          berno { gen_bernoulli_dist(col_s, p2) };
        std::vector<double> col (col_s);

        for (std::size_t i { 0 }; auto &val : col)  {
            val = (berno[i] ? 1.0 : -1.0) * expon[i];
            i += 1;
        }
        df.load_column<double>("z", std::move(col));

        jb_test_v<double>   jb;

        df.single_act_visit<double>("z", jb);

        assert(std::abs(jb.get_result() - 392.055) < 1e-3);
        assert(std::abs(jb.get_p_value() - 7.35058e-86) < 1e-80);
        assert(std::abs(jb.get_skewness() - -1.15893) < 1e-4);

        // Excess kurtosis should be clearly positive (leptokurtic)
        //
        assert(std::abs(jb.get_excess_kurtosis() - 2.0092) < 1e-4);
    }

    // Formula
    //
    {
        // Data: n=200 points split evenly between +1 and −1.
        // S = 0  (symmetric)
        // Raw kurtosis = E[X⁴]/E[X²]² = 1/1 = 1  → excess kurtosis = 1−3 = −2
        // JB = (200/6) * (0 + 4/4) = 200/6 ≈ 33.333
        //
        const std::size_t   col_s { 200 };
        std::vector<double> col(col_s);

        for (std::size_t i = 0; i < col_s; ++i)
            col[i] = (i % 2 == 0) ? 1.0 : -1.0;

        df.load_column<double>("A", std::move(col));

        jb_test_v<double>   jb;

        df.single_act_visit<double>("A", jb);

        assert(std::abs(jb.get_result() - 0.0) < 1e-9);
        assert(std::abs(jb.get_p_value() - 1.0) < 1e-9);
        assert(std::abs(jb.get_skewness() - 0.0) < 1e-9);
        assert(std::abs(jb.get_excess_kurtosis() - 0.0) < 1e-9);
    }
}

// -----------------------------------------------------------------------------

static void test_LjungBoxTestVisitor()  {

    std::cout << "\nTesting LjungBoxTestVisitor{ } ..." << std::endl;

    using MyDataFrame = StdDataFrame<unsigned long>;

    constexpr std::size_t   col_s { 500 };

    std::vector<unsigned long>  idx(col_s);

    std::iota(idx.begin(), idx.end(), 0UL);

    MyDataFrame df;

    df.load_index(std::move(idx));

    RandGenParams<double>   p;

    p.seed = 123;

    // White noise
    //
    {
        df.load_column<double>("x", gen_normal_dist<double>(col_s, p));

        lb_test_v<double>   lb { 10 };

        df.single_act_visit<double>("x", lb);

        assert(std::abs(lb.get_result() - 9.70203) < 0.00001);

        // Overall Q(10) should be small, p-value large
        //
        assert(std::abs(lb.get_p_value() - 0.467012) < 0.000001);

        // Result vectors are the right length
        //
        assert(lb.get_acf().size() == 10);
        assert(lb.get_q_stats().size() == 10);
        assert(lb.get_p_values().size() == 10);

        // All per-lag ACF should be close to 0
        //
        for (const auto &rho : lb.get_acf())
            assert(std::abs(rho) < 0.2);
        assert(std::abs(lb.get_acf()[0] - -0.025529) < 0.000001);
        assert(std::abs(lb.get_acf()[5] - -0.009931) < 0.000001);
        assert(std::abs(lb.get_acf()[9] - 0.072755) < 0.000001);

        // Q stats must be non-decreasing
        //
        for (std::size_t i = 1; i < lb.get_q_stats().size(); ++i)
            assert(lb.get_q_stats()[i] >= lb.get_q_stats()[i - 1]);
        assert(std::abs(lb.get_q_stats()[0] - 0.327812) < 0.000001);
        assert(std::abs(lb.get_q_stats()[5] - 1.28697) < 0.00001);
        assert(std::abs(lb.get_q_stats()[9] - 9.70203) < 0.00001);
    }

    // AR -- strong autocorrelation at lag 1
    //
    {
        auto                y = gen_normal_dist<double>(col_s, p);
        constexpr double    phi { 0.9 };

        for (std::size_t i = 1; i < col_s; ++i)
            y[i] = phi * y[i - 1] + y[i];

        df.load_column<double>("y", std::move(y));

        lb_test_v<double>   lb { 10 };

        df.single_act_visit<double>("y", lb);

        // Strong autocorrelation — Q should be very large, p near 0
        //
        assert(std::abs(lb.get_result() - 1305.37) < 0.01);
        assert(lb.get_p_value() < 1e-20);

        // ACF at lag 1 should be strongly positive
        //
        assert(std::abs(lb.get_acf()[0] - 0.874076) < 0.000001);
    }

    // Sine wave
    //
    {
        std::vector<double> z(col_s);
        constexpr double    freq { 0.1 };

        for (std::size_t i = 0; i < col_s; ++i)
            z[i] = std::sin(2.0 * M_PI * freq * static_cast<double>(i));

        df.load_column<double>("z", std::move(z));

        lb_test_v<double>   lb { 20 };

        df.single_act_visit<double>("z", lb);

        // Strong autocorrelation — Q should be very large, p near 0
        //
        assert(std::abs(lb.get_result() - 4909.6) < 0.1);
        assert(lb.get_p_value() < 1e-20);
    }

    // Formula wave
    //
    {
        std::vector<double> A(col_s);

        for (std::size_t i = 0; i < col_s; ++i)
            A[i] = (i % 2 == 0) ? 1.0 : -1.0;

        df.load_column<double>("A", std::move(A));

        LjungBoxTestVisitor<double> lb { 2 };

        df.single_act_visit<double>("A", lb);

        assert(std::abs(lb.get_result() - 1000.99) < 0.01);
        assert(lb.get_p_value() < 1e-20);

        // rho(1) should be very close to −1
        // rho(2) should be very close to +1
        //
        assert(lb.get_acf().size() == 2);
        assert(std::abs(lb.get_acf()[0] - -0.998) < 0.001);
        assert(std::abs(lb.get_acf()[1] - 0.996) < 0.001);

        // Verify Q(2) against the formula
        //
        const double nd { static_cast<double>(col_s) };
        const double r1 { lb.get_acf()[0] };
        const double r2 { lb.get_acf()[1] };
        const double q_exp {
            nd * (nd + 2.0) * (r1 * r1 / (nd - 1.0) + r2 * r2 / (nd - 2.0))
        };

        assert(std::abs(lb.get_q_stats()[1] - q_exp) < 1e-9);

        // p-value = chi2_survival(dof/2=1, Q/2) for each cumulative Q
        // For lag 1: dof=1, Q(1) large → p near 0
        //
        assert(lb.get_p_values()[0] < 1e-10);
        assert(lb.get_p_values()[1] < 1e-10);
    }

    // Degree of freedom (DOF) adjustment for ARIMA resdiduals
    //
    {
        df.load_column<double>("B", gen_normal_dist<double>(col_s, p));

        lb_test_v<double>   lb_raw { 10, 0 };  // no adjustment
        lb_test_v<double>   lb_adj { 10, 1 };  // AR(1) residuals

        df.single_act_visit<double>("B", lb_raw);
        df.single_act_visit<double>("B", lb_adj);

        // Q stats must be identical (adjustment only affects dof, not Q)
        //
        const auto  &qs_raw { lb_raw.get_q_stats() };
        const auto  &qs_adj { lb_adj.get_q_stats() };

        for (std::size_t i = 0; i < 10; ++i)
            assert(std::abs(qs_raw[i] - qs_adj[i]) < 1e-12);

        // ACF must be identical too
        //
        const auto  &acf_raw { lb_raw.get_acf() };
        const auto  &acf_adj { lb_adj.get_acf() };

        for (std::size_t i = 0; i < 10; ++i)
            assert(std::abs(acf_raw[i] - acf_adj[i]) < 1e-12);

        // p-values differ because dof differs.
        // With dof_adjust=1 each lag k uses dof=k-1 instead of dof=k.
        // For moderate Q values the χ^2(k-1) right tail is lighter than the
        // χ^2(k) right tail, so a smaller dof gives a smaller p-value.
        // At lag 1 dof clamps to 1 in both cases, so lag 0 is excluded.
        //
        const auto  &pv_raw { lb_raw.get_p_values() };
        const auto  &pv_adj { lb_adj.get_p_values() };

        for (std::size_t i = 1; i < 10; ++i)
            assert(pv_adj[i] < pv_raw[i]);

        assert(lb_raw.get_p_value() > lb_adj.get_p_value());
        assert(std::abs(lb_raw.get_result() - lb_adj.get_result()) < 1e-12);
    }
}

// -----------------------------------------------------------------------------

static void test_DurbinWatsonVisitor()  {

    std::cout << "\nTesting DurbinWatsonVisitor{ } ..." << std::endl;

    using MyDataFrame = StdDataFrame<unsigned long>;

    constexpr std::size_t   col_s { 500 };

    std::vector<unsigned long>  idx(col_s);

    std::iota(idx.begin(), idx.end(), 0UL);

    MyDataFrame df;

    df.load_index(std::move(idx));

    RandGenParams<double>   p;

    p.seed = 123;

    // Formula
    //
    {
        df.load_column("x", std::vector<double>{ 1.0, -1.0, 1.0, -1.0 },
                       nan_policy::dont_pad_with_nans);

        dw_test_v<double>   dw;

        df.single_act_visit<double>("x", dw);

        assert(std::abs(dw.get_result() - 3.0) < 1e-12);
        assert(std::abs(dw.get_rho() - -0.5) < 1e-12);

        // d=3 with default bounds (dL=1.5, dU=2.5): 4−dL=2.5, 4−dU=1.5
        // d=3 > 4−dU=1.5 and d=3 < 4−dL=2.5? No: 3 > 2.5 = 4−dL
        // So d > 4−dL → negative_autocorr
        //
        assert(dw.get_result_category() == dw_autocorr_t::negative_autocorr);
    }

    // White noise
    //
    {
        df.load_column("y", gen_normal_dist<double>(col_s, p),
                       nan_policy::dont_pad_with_nans);

        dw_test_v<double>   dw;

        df.single_act_visit<double>("y", dw);

        // d should be close to 2 for white noise
        //
        assert(std::abs(dw.get_result() - 2.04668) < 1e-5);
        assert(std::abs(dw.get_rho() - -0.0233394) < 1e-7);
        assert(dw.get_result_category() == dw_autocorr_t::inconclusive);
    }

    // Positive correlation
    //
    {
        auto                z = gen_normal_dist<double>(col_s, p);
        constexpr double    phi { 0.9 };

        for (std::size_t i = 1; i < col_s; ++i)
            z[i] = phi * z[i - 1] + z[i];

        df.load_column("z", std::move(z));

        dw_test_v<double>   dw;

        df.single_act_visit<double>("z", dw);

        assert(std::abs(dw.get_result() - 0.248076) < 1e-6);
        assert(std::abs(dw.get_rho() - 0.875962) < 1e-6);
        assert(dw.get_result_category() == dw_autocorr_t::positive_autocorr);
    }

    // Negative correlation
    //
    {
        auto                A = gen_normal_dist<double>(col_s, p);
        constexpr double    phi { -0.9 };

        for (std::size_t i = 1; i < col_s; ++i)
            A[i] = phi * A[i - 1] + A[i];

        df.load_column<double>("A", std::move(A));

        dw_test_v<double>   dw;

        df.single_act_visit<double>("A", dw);

        // d should be well above 4−dL = 2.5
        //
        assert(std::abs(dw.get_result() - 3.86027) < 1e-5);
        assert(std::abs(dw.get_rho() - -0.930136) < 1e-6);
        assert(dw.get_result_category() == dw_autocorr_t::negative_autocorr);
    }

    // Rho formula
    //
    {
        for (double phi : { -0.8, -0.4, 0.0, 0.4, 0.8 })  {
            auto    B = gen_normal_dist<double>(col_s, p);

            for (std::size_t i = 1; i < col_s; ++i)
                B[i] = phi * B[i - 1] + B[i];

            df.load_column("B", std::move(B));

            dw_test_v<double>   dw;

            df.single_act_visit<double>("B", dw);

            const double    d { dw.get_result() };
            const double    rho { dw.get_rho() };

            // The visitor formula: rho = 1 − d/2
            //
            assert(std::abs(rho - (1.0 - d / 2.0)) < 1e-12);

            // For large n, sample rho ≈ phi, so d ≈ 2(1−phi)
            //
            assert(std::abs(d - 2.0 * (1.0 - phi)) < 0.3);
        }
    }

    // Custom bounds
    //
    {
        auto                C = gen_normal_dist<double>(col_s, p);
        constexpr double    phi { 0.6 };

        for (std::size_t i = 1; i < col_s; ++i)
            C[i] = phi * C[i - 1] + C[i];

        df.load_column<double>("C", std::move(C));

        DurbinWatsonVisitor<double> dw_default { 1.5, 2.5 };
        DurbinWatsonVisitor<double> dw_tight { 0.5, 0.6 };

        df.single_act_visit<double>("C", dw_default);
        df.single_act_visit<double>("C", dw_tight);

        // d value must be identical (bounds don't affect the statistic)
        //
        assert((std::abs(dw_default.get_result() -
                         dw_tight.get_result()) < 1e-12));
        assert((std::abs(dw_default.get_rho() -
                         dw_tight.get_rho()) < 1e-12));

        // Under default bounds d<1.5 → positive_autocorr
        //
        assert((dw_default.get_result_category() ==
                dw_autocorr_t::positive_autocorr));

        // Under very tight bounds d>dU=0.6 and d<4−dU=3.4 → no_autocorr
        //
        assert(dw_tight.get_result_category() == dw_autocorr_t::no_autocorr);
    }

    // Zero residuals
    //
    {
        df.load_column<double>("D", std::vector<double>(col_s, 0));

        DurbinWatsonVisitor<double> dw;

        df.single_act_visit<double>("D", dw);

        assert(dw.get_result() == 2.0);
        assert(dw.get_rho() == 0.0);
        assert(dw.get_result_category() == dw_autocorr_t::no_autocorr);
    }
}

// -----------------------------------------------------------------------------

static void test_SilhouetteScoreVisitor()  {

    std::cout << "\nTesting SilhouetteScoreVisitor{ } ..." << std::endl;

    using MyDataFrame = StdDataFrame<unsigned long>;

    constexpr std::size_t   col_s { 100 };

    std::vector<unsigned long>  idx(col_s);

    std::iota(idx.begin(), idx.end(), 0UL);

    MyDataFrame df;

    df.load_index(std::move(idx));

    // Two clusters
    //
    {
        df.load_column("x1", std::vector<double>{ 0.0, 1.0, 10.0, 11.0 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lbl1", std::vector<long>{ 0, 0, 1, 1 },
                       nan_policy::dont_pad_with_nans);

        sil_score_v<double> sil;

        df.single_act_visit<double, long>("x1", "lbl1", sil);

        // All scores should be > 0.9 for perfectly separated clusters
        //
        for (const auto &s : sil.get_result())
            assert(s > 0.9);

        // Mean score ≈ same as individual scores
        //
        assert(sil.get_mean_score() > 0.9);
    }

    // Three tight clusters
    //
    {
        df.load_column("x2",
                        std::vector<double>{ 0.0, 0.1, 0.2, 10.0, 10.1,
                                             10.2, 20.0, 20.1, 20.2 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lbl2", std::vector<long>{ 0, 0, 0, 1, 1, 1, 2, 2, 2 },
                       nan_policy::dont_pad_with_nans);

        sil_score_v<double> sil;

        df.single_act_visit<double, long>("x2", "lbl2", sil);

        for (const auto &s : sil.get_result())
            assert(s > 0.99);
        assert(sil.get_mean_score() > 0.99);
    }

    // Overlapping clusters
    //
    {
        df.load_column("x3", std::vector<double>{ 0.0, 5.0, 2.0, 10.0 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lbl3", std::vector<long>{ 0, 0, 1, 1 },
                       nan_policy::dont_pad_with_nans);

        sil_score_v<double> sil;

        df.single_act_visit<double, long>("x3", "lbl3", sil);

        assert(std::abs(sil.get_result()[0] - 0.519231) < 1e-6);
        assert(std::abs(sil.get_result()[1] - -0.32) < 1e-2);
        assert(std::abs(sil.get_result()[2] - -0.898438) < 1e-6);
        assert(std::abs(sil.get_result()[3] - -0.0234375) < 1e-7);
        assert(sil.get_mean_score() < 0.0);
    }

    // Singleton clusters
    //
    {
        df.load_column("x4", std::vector<double>{ 0.0,  10.0, 11.0 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lbl4", std::vector<long>{ 0, 1, 1 },
                       nan_policy::dont_pad_with_nans);

        sil_score_v<double> sil;

        df.single_act_visit<double, long>("x4", "lbl4", sil);

        // Point 0 is a singleton -> score must be 0
        //
        assert(std::abs(sil.get_result()[0] - 0.0) < 1e-10);

        // Points 1 and 2 are in a proper cluster -> positive scores
        //
        assert(std::abs(sil.get_result()[1] - 0.99) < 1e-3);
        assert(std::abs(sil.get_result()[2] - 0.991736) < 1e-6);
        assert(std::abs(sil.get_mean_score() - 0.660579) < 1e-6);
    }

    // Noise points
    //
    {
        df.load_column("x5", std::vector<double>{ 5.0, 0.0, 1.0, 10.0, 11.0 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lbl5", std::vector<long>{ -1, 0, 0, 1, 1 },
                       nan_policy::dont_pad_with_nans);

        sil_score_v<double> sil;

        df.single_act_visit<double, long>("x5", "lbl5", sil);

        // Noise point score must be 0
        //
        assert(std::abs(sil.get_result()[0] - 0.0) < 1e-10);

        // Non-noise points should have high scores (well-separated clusters)
        //
        assert(std::abs(sil.get_result()[1] - 0.99095) < 1e-5);
        assert(std::abs(sil.get_result()[2] - 0.98895) < 1e-5);
        assert(std::abs(sil.get_result()[3] - 0.98895) < 1e-5);
        assert(std::abs(sil.get_result()[4] - 0.99095) < 1e-5);
        assert(std::abs(sil.get_mean_score() - 0.98995) < 1e-5);
    }

    // Single cluster
    //
    {
        df.load_column("x6", std::vector<double>{ 1.0, 2.0, 3.0, 4.0 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lbl6", std::vector<long>{ 0, 0, 0, 0 },
                       nan_policy::dont_pad_with_nans);

        sil_score_v<double> sil;

        df.single_act_visit<double, long>("x6", "lbl6", sil);

        // Cannot compute silhouette without at least 2 clusters
        //
        assert(sil.get_mean_score() == 0.0);
        for (const auto s : sil.get_result())
            assert(s == 0.0);
    }

    // Score range
    //
    {
        df.load_column("x6", std::vector<double>{ 1,2,3,4,5,6,7,8,9,10,11,12 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lbl6", std::vector<long>{ 0,0,0,0,1,1,1,1,2,2,2,2},
                       nan_policy::dont_pad_with_nans);

        sil_score_v<double> sil;

        df.single_act_visit<double, long>("x6", "lbl6", sil);

        for (const auto s : sil.get_result())
            assert(s > 0.1 && s < 1.0);
        assert(std::abs(sil.get_mean_score() - 0.703015) < 1e-6);
    }

    // Custom distance
    //
    {
        df.load_column("x7", std::vector<double>{ 0.0, 1.0, 10.0, 11.0 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lbl7", std::vector<long>{ 0, 0, 1, 1 },
                       nan_policy::dont_pad_with_nans);

        // Absolute difference: dist(x, y) = |x - y|
        //
        auto               abs_dist =
            [](const double &x, const double &y) -> double  {
                return (std::abs(x - y));
            };
        sil_score_v<double> sil { abs_dist };

        df.single_act_visit<double, long>("x7", "lbl7", sil);

        assert(std::abs(sil.get_result()[0] - 0.904762) < 1e-6);
        assert(std::abs(sil.get_result()[1] - 0.894737) < 1e-6);
        assert(std::abs(sil.get_result()[2] - 0.894737) < 1e-6);
        assert(std::abs(sil.get_result()[3] - 0.904762) < 1e-6);
        assert(std::abs(sil.get_mean_score() - 0.899749) < 1e-6);
    }
}

// -----------------------------------------------------------------------------

static void test_DaviesBouldinIndexVisitor()  {

    std::cout << "\nTesting DaviesBouldinIndexVisitor{ } ..." << std::endl;

    using MyDataFrame = StdDataFrame<unsigned long>;

    constexpr std::size_t   col_s { 100 };

    std::vector<unsigned long>  idx(col_s);

    std::iota(idx.begin(), idx.end(), 0UL);

    MyDataFrame df;

    df.load_index(std::move(idx));

    // Analytics
    //
    {
        df.load_column("x1", std::vector<double>{ 0.0, 2.0, 10.0, 12.0 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lbl1", std::vector<long>{ 0, 0, 1, 1 },
                       nan_policy::dont_pad_with_nans);

        db_index_v<double>  db;

        df.single_act_visit<double, long>("x1", "lbl1", db);

        // DB index
        //
        assert(std::abs(db.get_result() - 0.02) < 1e-9);

        assert(db.get_scatter().size() == 2);
        assert(std::abs(db.get_scatter()[0] - 1.0) < 1e-9);
        assert(std::abs(db.get_scatter()[1] - 1.0) < 1e-9);

        assert(db.get_worst_ratio().size() == 2);
        assert(std::abs(db.get_worst_ratio()[0] - 0.02) < 1e-9);
        assert(std::abs(db.get_worst_ratio()[1] - 0.02) < 1e-9);

        assert(db.get_centroids().size() == 2);
        assert(std::abs(db.get_centroids()[0] - 1.0)  < 1e-9);
        assert(std::abs(db.get_centroids()[1] - 11.0) < 1e-9);
    }

    // Well separated
    //
    {
        df.load_column("x2", std::vector<double>{ 0.0, 0.1, 0.2,
                                                  100.0, 100.1, 100.2,
                                                  200.0, 200.1, 200.2 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lbl2", std::vector<long>{ 0, 0, 0, 1, 1, 1, 2, 2, 2 },
                       nan_policy::dont_pad_with_nans);

        db_index_v<double>  db;

        df.single_act_visit<double, long>("x2", "lbl2", db);

        // Three clusters very far apart, each tight -> DB close to 0
        //
        assert(std::abs(db.get_result() - 1.33333e-06) < 1e-9);

        assert(db.get_scatter().size() == 3);
        assert(std::abs(db.get_scatter()[0] - 0.00666667) < 1e-8);
        assert(std::abs(db.get_scatter()[2] - 0.00666667) < 1e-8);

        assert(db.get_worst_ratio().size() == 3);
        assert(std::abs(db.get_worst_ratio()[0] - 1.33333e-06) < 1e-9);
        assert(std::abs(db.get_worst_ratio()[2] - 1.33333e-06) < 1e-9);

        assert(db.get_centroids().size() == 3);
        assert(std::abs(db.get_centroids()[0] - 0.1)  < 1e-6);
        assert(std::abs(db.get_centroids()[1] - 100.1) < 1e-6);
        assert(std::abs(db.get_centroids()[2] - 200.1) < 1e-6);
    }

    // Poor separation
    //
    {
        df.load_column("x3",
                       std::vector<double>{ 0, 10, 20, 30, 1, 11, 21, 31 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lbl3", std::vector<long>{ 0, 0, 0, 0, 1, 1, 1, 1 },
                       nan_policy::dont_pad_with_nans);

        db_index_v<double>  db;

        df.single_act_visit<double, long>("x3", "lbl3", db);

        // Centroids: u0=15, u1=16 -> very close, large scatter -> large DB
        //
        assert(std::abs(db.get_result() - 250.0) < 1e-6);

        assert(db.get_scatter().size() == 2);
        assert(std::abs(db.get_scatter()[0] - 125.0) < 1e-6);
        assert(std::abs(db.get_scatter()[1] - 125.0) < 1e-6);

        assert(db.get_worst_ratio().size() == 2);
        assert(std::abs(db.get_worst_ratio()[0] - 250.0) < 1e-6);
        assert(std::abs(db.get_worst_ratio()[1] - 250.0) < 1e-6);

        assert(db.get_centroids().size() == 2);
        assert(std::abs(db.get_centroids()[0] - 15.0)  < 1e-6);
        assert(std::abs(db.get_centroids()[1] - 16.0) < 1e-6);
    }

    // Singleton
    //
    {
        df.load_column("x4", std::vector<double>{ 5.0, 10.0, 12.0 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lbl4", std::vector<long>{ 0, 1, 1 },
                       nan_policy::dont_pad_with_nans);

        db_index_v<double>  db;

        df.single_act_visit<double, long>("x4", "lbl4", db);

        assert(std::abs(db.get_result() - 0.0277778) < 1e-7);

        assert(db.get_scatter().size() == 2);
        assert(std::abs(db.get_scatter()[0] - 0.0) < 1e-9);
        assert(std::abs(db.get_scatter()[1] - 1.0) < 1e-9);

        assert(db.get_worst_ratio().size() == 2);
        assert(std::abs(db.get_worst_ratio()[0] - 0.0277778) < 1e-7);
        assert(std::abs(db.get_worst_ratio()[1] - 0.0277778) < 1e-7);

        assert(db.get_centroids().size() == 2);
        assert(std::abs(db.get_centroids()[0] - 5.0)  < 1e-6);
        assert(std::abs(db.get_centroids()[1] - 11.0) < 1e-6);
    }

    // Noise points
    //
    {
        df.load_column("x5_noise",
                       std::vector<double>{ 5.0, 0.0, 2.0, 10.0, 12.0 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lbl5_noise", std::vector<long>{ -1, 0, 0, 1, 1 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("x5_clean",
                       std::vector<double>{ 0.0, 2.0, 10.0, 12.0 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lbl5_clean", std::vector<long>{ 0, 0, 1, 1 },
                       nan_policy::dont_pad_with_nans);

        db_index_v<double>  db_noise;
        db_index_v<double>  db_clean;

        df.single_act_visit<double, long>("x5_noise", "lbl5_noise", db_noise);
        df.single_act_visit<double, long>("x5_clean", "lbl5_clean", db_clean);

        assert(std::abs(db_noise.get_result() - db_clean.get_result()) < 1e-9);
        assert(std::abs(db_noise.get_centroids()[0] -
                        db_clean.get_centroids()[0]) < 1e-9);
        assert(std::abs(db_noise.get_centroids()[1] -
                        db_clean.get_centroids()[1]) < 1e-9);
        assert(std::abs(db_noise.get_worst_ratio()[0] -
                        db_clean.get_worst_ratio()[0]) < 1e-9);
        assert(std::abs(db_noise.get_worst_ratio()[1] -
                        db_clean.get_worst_ratio()[1]) < 1e-9);
    }

    // Custom distance
    //
    {
        df.load_column("x6", std::vector<double>{ 0.0, 2.0, 10.0, 12.0 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lbl6", std::vector<long>{ 0, 0, 1, 1 },
                       nan_policy::dont_pad_with_nans);

        // Absolute difference: dist(x, y) = |x - y|
        //
        auto                                abs_dist =
            [](const double &x, const double &y) -> double  {
                return (std::abs(x - y));
            };
        DaviesBouldinIndexVisitor<double>   db_def;
        DaviesBouldinIndexVisitor<double>   db_abs { abs_dist };

        df.single_act_visit<double, long>("x6", "lbl6", db_def);
        df.single_act_visit<double, long>("x6", "lbl6", db_abs);

        assert(std::abs(db_def.get_result() - 0.02) < 1e-6);
        assert(std::abs(db_abs.get_result() - 0.2) < 1e-6);

        assert(std::abs(db_def.get_scatter()[0] - 1.0) < 1e-6);
        assert(std::abs(db_def.get_scatter()[1] - 1.0) < 1e-6);
        assert(std::abs(db_abs.get_scatter()[0] - 1.0) < 1e-6);
        assert(std::abs(db_abs.get_scatter()[1] - 1.0) < 1e-6);

        assert(std::abs(db_def.get_worst_ratio()[0] - 0.02) < 1e-6);
        assert(std::abs(db_def.get_worst_ratio()[1] - 0.02) < 1e-6);
        assert(std::abs(db_abs.get_worst_ratio()[0] - 0.2) < 1e-6);
        assert(std::abs(db_abs.get_worst_ratio()[1] - 0.2) < 1e-6);

        assert(std::abs(db_def.get_centroids()[0] - 1.0) < 1e-6);
        assert(std::abs(db_def.get_centroids()[1] - 11.0) < 1e-6);
        assert(std::abs(db_abs.get_centroids()[0] - 1.0) < 1e-6);
        assert(std::abs(db_abs.get_centroids()[1] - 11.0) < 1e-6);
    }

    // Multidimensional
    //
    {
        using point_t = std::array<double, 2>;
        using point_vec = std::vector<point_t>;

        point_vec           pts = {
            point_t{ 0.0, 0.0 }, point_t{ 1.0, 0.0 }, point_t{ 0.0, 1.0 },
            point_t{ 10.0, 10.0 }, point_t{ 11.0, 10.0 }, point_t{ 10.0, 11.0 }
        };
        std::vector<long>   lbl = { 0, 0, 0, 1, 1, 1 };

        df.load_column("x7", std::move(pts), nan_policy::dont_pad_with_nans);
        df.load_column("lbl7", std::move(lbl), nan_policy::dont_pad_with_nans);

        db_index_v<point_t> db;

        df.single_act_visit<point_t, long>("x7", "lbl7", db);
    }
}

// -----------------------------------------------------------------------------

static void test_CalinskiHarabaszVisitor()  {

    std::cout << "\nTesting CalinskiHarabaszVisitor{ } ..." << std::endl;

    using MyDataFrame = StdDataFrame<unsigned long>;

    constexpr std::size_t   col_s { 100 };

    std::vector<unsigned long>  idx(col_s);

    std::iota(idx.begin(), idx.end(), 0UL);

    MyDataFrame df;

    df.load_index(std::move(idx));

    // Analytics
    //
    {
        df.load_column("x1", std::vector<double>{ 0.0, 2.0, 10.0, 12.0 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lbl1", std::vector<long>{ 0, 0, 1, 1 },
                       nan_policy::dont_pad_with_nans);

        ch_index_v<double>  ch;

        df.single_act_visit<double, long>("x1", "lbl1", ch);

        // CH = 50
        //
        assert(std::abs(ch.get_result() - 50.0) < 1e-9);

        assert(std::abs(ch.get_bgss() - 100.0) < 1e-9);
        assert(std::abs(ch.get_wgss() - 4.0) < 1e-9);

        // Per-cluster WGSS: C0=2, C1=2
        //
        assert(ch.get_cluster_wgss().size() == 2);
        assert(std::abs(ch.get_cluster_wgss()[0] - 2.0) < 1e-9);
        assert(std::abs(ch.get_cluster_wgss()[1] - 2.0) < 1e-9);

        assert(ch.get_centroids().size() == 2);
        assert(std::abs(ch.get_centroids()[0] - 1.0)  < 1e-9);
        assert(std::abs(ch.get_centroids()[1] - 11.0) < 1e-9);

        assert(std::abs(ch.get_global_centroid() - 6.0) < 1e-9);
    }

    // Well separated
    //
    {
        df.load_column("x2",
                       std::vector<double>{ 0.0, 0.1, 0.2,
                                            100.0, 100.1, 100.2,
                                            200.0, 200.1, 200.2 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lbl2",
                       std::vector<long>{ 0, 0, 0,  1, 1, 1,  2, 2, 2 },
                       nan_policy::dont_pad_with_nans);

        ch_index_v<double>  ch;

        df.single_act_visit<double, long>("x2", "lbl2", ch);

        // High BGSS relative to WGSS → very large CH
        //
        assert(std::abs(ch.get_result() - 3e+06) < 1e-6);

        assert(std::abs(ch.get_bgss() - 60000.0) < 1e-5);
        assert(std::abs(ch.get_wgss() - 0.06) < 1e-5);

        assert(ch.get_cluster_wgss().size() == 3);
        assert(std::abs(ch.get_cluster_wgss()[0] - 0.02) < 1e-6);
        assert(std::abs(ch.get_cluster_wgss()[1] - 0.02) < 1e-6);
        assert(std::abs(ch.get_cluster_wgss()[2] - 0.02) < 1e-6);

        assert(ch.get_centroids().size() == 3);
        assert(std::abs(ch.get_centroids()[0] - 0.1)  < 1e-6);
        assert(std::abs(ch.get_centroids()[1] - 100.1) < 1e-6);
        assert(std::abs(ch.get_centroids()[2] - 200.1) < 1e-6);

        assert(std::abs(ch.get_global_centroid() - 100.1) < 1e-6);
    }

    // Poor separation
    //
    {
        df.load_column("x3",
                       std::vector<double>{ 0, 10, 20, 30, 1, 11, 21, 31 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lbl3", std::vector<long>{ 0, 0, 0, 0, 1, 1, 1, 1 },
                       nan_policy::dont_pad_with_nans);

        ch_index_v<double>  ch;

        df.single_act_visit<double, long>("x3", "lbl3", ch);

        // BGSS tiny (centroids near each other), WGSS large -> small CH
        //
        assert(std::abs(ch.get_result() - 0.012) < 1e-6);

        assert(std::abs(ch.get_bgss() - 2.0) < 1e-9);
        assert(std::abs(ch.get_wgss() - 1000.0) < 1e-9);

        assert(ch.get_cluster_wgss().size() == 2);
        assert(std::abs(ch.get_cluster_wgss()[0] - 500.0) < 1e-6);
        assert(std::abs(ch.get_cluster_wgss()[1] - 500.0) < 1e-6);

        assert(ch.get_centroids().size() == 2);
        assert(std::abs(ch.get_centroids()[0] - 15.0)  < 1e-6);
        assert(std::abs(ch.get_centroids()[1] - 16.0) < 1e-6);

        assert(std::abs(ch.get_global_centroid() - 15.5) < 1e-6);
    }

    // Monotonicity
    //
    {
        // Same centroid positions, decreasing within-cluster spread
        //
        df.load_column("lose_x", std::vector<double>{ 0, 4, 20, 24 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("lose_lbl", std::vector<long>{ 0, 0,  1,  1 },
                       nan_policy::dont_pad_with_nans);

        df.load_column("tight_x", std::vector<double>{ 1, 3, 21, 23 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("tight_lbl", std::vector<long>{ 0, 0,  1,  1 },
                       nan_policy::dont_pad_with_nans);

        df.load_column("vtight_x", std::vector<double>{ 1.9, 2.1, 21.9, 22.1 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("vtight_lbl", std::vector<long>{ 0, 0, 1, 1 },
                       nan_policy::dont_pad_with_nans);

        ch_index_v<double>  ch_l, ch_t, ch_v;

        df.single_act_visit<double, long>("lose_x", "lose_lbl", ch_l);
        df.single_act_visit<double, long>("tight_x", "tight_lbl", ch_t);
        df.single_act_visit<double, long>("vtight_x", "vtight_lbl", ch_v);

        // Tighter clusters -> higher CH
        //
        assert(ch_l.get_result() < ch_t.get_result());
        assert(ch_t.get_result() < ch_v.get_result());
    }

    // Separation monotonicity
    //
    {
        // Same within-cluster spread, increasing inter-centroid gap
        //
        df.load_column("close_x", std::vector<double>{ 0, 1, 3, 4 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("close_lbl", std::vector<long>{ 0, 0,  1,  1 },
                       nan_policy::dont_pad_with_nans);

        df.load_column("far_x", std::vector<double>{ 0, 1, 10, 11 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("far_lbl", std::vector<long>{ 0, 0,  1,  1 },
                       nan_policy::dont_pad_with_nans);

        df.load_column("vfar_x", std::vector<double>{ 0, 1, 100, 101 },
                       nan_policy::dont_pad_with_nans);
        df.load_column("vfar_lbl", std::vector<long>{ 0, 0, 1, 1 },
                       nan_policy::dont_pad_with_nans);

        ch_index_v<double>  ch_c, ch_f, ch_v;

        df.single_act_visit<double, long>("close_x", "close_lbl", ch_c);
        df.single_act_visit<double, long>("far_x", "far_lbl", ch_f);
        df.single_act_visit<double, long>("vfar_x", "vfar_lbl", ch_v);

        // More separation -> higher BGSS, same WGSS -> higher CH
        //
        assert(ch_c.get_result() < ch_f.get_result());
        assert(ch_f.get_result() < ch_v.get_result());
    }

    // Multidimensional
    //
    {
        using point_t = std::array<double, 2>;
        using point_vec = std::vector<point_t>;

        point_vec           pts = {
            point_t{ 0.0, 0.0 }, point_t{ 1.0, 0.0 }, point_t{ 0.0, 1.0 },
            point_t{ 10.0, 10.0 }, point_t{ 11.0, 10.0 }, point_t{ 10.0, 11.0 }
        };
        std::vector<long>   lbl = { 0, 0, 0, 1, 1, 1 };

        df.load_column("x4", std::move(pts), nan_policy::dont_pad_with_nans);
        df.load_column("lbl4", std::move(lbl), nan_policy::dont_pad_with_nans);

        CalinskiHarabaszVisitor<point_t>    ch;

        df.single_act_visit<point_t, long>("x4", "lbl4", ch);

        const double    n { 6.0 }, k { 2.0 };
        const double    bgss { ch.get_bgss() };
        const double    wgss { ch.get_wgss() };

        // Hand verify CH from components
        //
        const double    ch_from_parts { (bgss / (k - 1.0)) / (wgss / (n - k)) };

        assert(std::abs(ch.get_result() - ch_from_parts) < 1e-9);

        // BGSS and WGSS must both be positive
        //
        assert(bgss > 0.0);
        assert(wgss > 0.0);

        // Per-cluster WGSS must sum to total WGSS
        //
        double  sum_cluster { 0.0 };

        for (const auto &w : ch.get_cluster_wgss())
            sum_cluster += w;
        assert(std::abs(sum_cluster - wgss) < 1e-9);
    }
}

// -----------------------------------------------------------------------------

static void test_AnomalyDetectByIsoForestVisitor()  {

    std::cout << "\nTesting AnomalyDetectByIsoForestVisitor{ } ..."
              << std::endl;

    using MyDataFrame = StdDataFrame<unsigned long>;

    constexpr std::size_t   col_s { 500 };

    std::vector<unsigned long>  idx(col_s);

    std::iota(idx.begin(), idx.end(), 0UL);

    MyDataFrame df;

    df.load_index(std::move(idx));

    // Score range
    //
    {
        RandGenParams<double>   p;

        p.seed = 123;

        auto    x1 = gen_normal_dist<double>(300, p);

        df.load_column("x1", std::move(x1), nan_policy::dont_pad_with_nans);

        and_isoforest_v<double>  iso { 100, 10, 0.7 };

        df.single_act_visit<double>("x1", iso);

        assert(iso.get_scores().size() == 300);
        for (const double s : iso.get_scores())  {
            assert(s > 0.0);
            assert(s <= 1.0);
        }

        assert(iso.get_result().size() == 4);
        assert(iso.get_result()[0] == 56);
        assert(iso.get_result()[1] == 123);
        assert(iso.get_result()[2] == 208);
        assert(iso.get_result()[3] == 270);
    }

    // Obvious outlier
    //
    {
        RandGenParams<double>   p;

        p.seed = 123;
        p.mean = 0;
        p.std = 1;

        auto    x2 = gen_normal_dist<double>(200, p);

        x2.push_back(1000.0);  // index 200 — obvious outlier
        df.load_column("x2", std::move(x2), nan_policy::dont_pad_with_nans);

        and_isoforest_v<double>  iso { 100, 10, 0.8 };

        df.single_act_visit<double>("x2", iso);

        // Outlier at index 200 must have the highest (or near-highest) score
        //
        double  max_normal { 0.0 };

        for (std::size_t i { 0 }; i < 200; ++i)
            max_normal = std::max(max_normal, iso.get_scores()[i]);

        // Outlier score significantly exceeds the max normal score
        //
        assert(iso.get_scores()[200] > max_normal * 1.2);
        assert(iso.get_scores()[200] > 0.8);

    }

    // Obvious outlier 2
    //
    {
        RandGenParams<double>   p;

        p.seed = 123;
        p.mean = 0;
        p.std = 1;

        auto    x3 = gen_normal_dist<double>(200, p);

        x3.push_back(100.0);   // index 200 — obvious outlier
        x3.push_back(-100.0);  // index 201 — obvious outlier
        x3.push_back(200.0);   // index 202 — obvious outlier
        df.load_column("x3", std::move(x3), nan_policy::dont_pad_with_nans);

        and_isoforest_v<double>  iso { 100, 10, 0.7 };

        df.single_act_visit<double>("x3", iso);

        assert(iso.get_result().size() == 3);
        assert(iso.get_result()[0] == 200);
        assert(iso.get_result()[1] == 201);
        assert(iso.get_result()[2] == 202);

        // Scores for outliers must be clearly higher than the median normal
        // score
        //
        assert(iso.get_scores()[200] > 0.8);
        assert(iso.get_scores()[201] > 0.8);
        assert(iso.get_scores()[202] > 0.8);

    }

    // No false positives
    //
    {
        RandGenParams<double>   p;

        p.seed = 123;

        auto    x4 = gen_normal_dist<double>(300, p);

        df.load_column("x4", std::move(x4), nan_policy::dont_pad_with_nans);

        and_isoforest_v<double>  iso { 100, 12, 0.85 };

        df.single_act_visit<double>("x4", iso);

        assert(iso.get_result().size() == 0);
    }

    // Score monotone
    //
    {
        // Run 5 separate forests, each with one outlier at increasing
        // distance. Scores should be non-decreasing as distance increases.
        //
        const std::vector<double>   distances = { 10, 20, 50, 100, 500 };
        double                      prev_score { 0 };
        RandGenParams<double>       p;

        p.seed = 123;
        p.mean = 0;
        p.std = 1;
        for (std::size_t i { 0 }; double dist : distances)  {
            auto        x = gen_normal_dist<double>(150, p);
            std::string col_name = std::to_string(i++) + "x";

            x.push_back(dist);  // outlier at the end
            df.load_column(col_name.c_str(), std::move(x),
                           nan_policy::dont_pad_with_nans);

            and_isoforest_v<double>  iso { 150, 10, 0.3 };

            df.single_act_visit<double>(col_name.c_str(), iso);

            const double    s { iso.get_scores().back() };

            // Allow tiny variance across runs
            //
            assert(s >= (prev_score - 0.05));
            prev_score = s;
        }
    }

    // Integer type
    //
    {
        constexpr int       data_s { 50 };
        std::vector<int>    i1(data_s);

        for (int i = 0; i < data_s; ++i)
            i1[i] = i % 10;  // values 0-9 cycling
        i1[25] = 999;   // clear outlier
        df.load_column("i1", std::move(i1), nan_policy::dont_pad_with_nans);

        and_isoforest_v<int>    iso { 100, 10, 0.55 };

        df.single_act_visit<int>("i1", iso);

        assert(iso.get_result().size() == 1);
        assert(iso.get_result()[0] == 25);

        assert(iso.get_scores().size() == data_s);
        for (std::size_t i { 0 }; const double score : iso.get_scores())
            if (i++ == 25)  assert(score > 0.55);
            else  assert(score < 0.55);
    }
}

// -----------------------------------------------------------------------------

static void test_DivergenceVisitor()  {

    std::cout << "\nTesting DivergenceVisitor{ } ..." << std::endl;

    using MyDataFrame = StdDataFrame<unsigned long>;

    MyDataFrame                 df;
    std::vector<unsigned long>  idx = {
        0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19
    };

    df.load_index(std::move(idx));

    // 1-D quadratic
    //
    {
        std::vector<double> F = { 0.0, 1.0, 4.0, 9.0, 16.0 };
        std::vector<double> c = { 0.0, 1.0, 2.0, 3.0,  4.0 };

        df.load_column("F1", std::move(F), nan_policy::dont_pad_with_nans);
        df.load_column("c1", std::move(c), nan_policy::dont_pad_with_nans);

        DivergenceVisitor<double>   div;

        df.single_act_visit<double, double>("F1", "c1", div);

        const auto  &r = div.get_result();

        assert(r.size() == 5);
        assert(std::abs(r[0] - 1.0) < 1e-9);  // forward FD
        assert(std::abs(r[1] - 2.0) < 1e-9);  // central
        assert(std::abs(r[2] - 4.0) < 1e-9);
        assert(std::abs(r[3] - 6.0) < 1e-9);
        assert(std::abs(r[4] - 7.0) < 1e-9);  // backward FD
    }

    // 1-D constant
    //
    {
        std::vector<double> F(6, 5.0);
        std::vector<double> c(6);

        std::iota(c.begin(), c.end(), 0.0);
        df.load_column("F2", std::move(F), nan_policy::dont_pad_with_nans);
        df.load_column("c2", std::move(c), nan_policy::dont_pad_with_nans);

        DivergenceVisitor<double>   div;

        df.single_act_visit<double, double>("F2", "c2", div);

        assert(div.get_result().size() == 6);
        for (const double v : div.get_result())
            assert(std::abs(v) < 1e-12);
    }

    // 2-D linear
    //
    {
        using A2 = std::array<double, 2>;

        std::vector<A2> F = { {0, 0}, {1, 1}, {2, 2}, {3, 3} };
        std::vector<A2> c = { {0, 0}, {1, 1}, {2, 2}, {3, 3} };

        df.load_column("F3", std::move(F), nan_policy::dont_pad_with_nans);
        df.load_column("c3", std::move(c), nan_policy::dont_pad_with_nans);

        DivergenceVisitor<A2>   div;

        df.single_act_visit<A2, A2>("F3", "c3", div);

        const auto &r = div.get_result();

        assert(r.size() == 4);
        for (const double v : r)
            assert(std::abs(v - 2.0) < 1e-9);
    }

    // 2-D quadratic
    //
    {
        using A2 = std::array<double, 2>;

        std::vector<A2> F = { {0, 0}, {1, 1}, {4, 4}, {9, 9} };
        std::vector<A2> c = { {0, 0}, {1, 1}, {2, 2}, {3, 3} };

        df.load_column("F4", std::move(F), nan_policy::dont_pad_with_nans);
        df.load_column("c4", std::move(c), nan_policy::dont_pad_with_nans);

        DivergenceVisitor<A2>   div;

        df.single_act_visit<A2, A2>("F4", "c4", div);

        const auto &r = div.get_result();

        assert(r.size() == 4);
        assert(std::abs(r[0] - 2.0) < 1e-9);
        assert(std::abs(r[1] - 4.0) < 1e-9);
        assert(std::abs(r[2] - 8.0) < 1e-9);
        assert(std::abs(r[3] - 10.0) < 1e-9);
    }

    // 3-D identity
    //
    {
        using A3 = std::array<double, 3>;

        std::vector<A3> F, c;

        for (double v { 0.0 }; v <= 4.0; v += 1.0)  {
            F.push_back({ v, v, v });
            c.push_back({ v, v, v });
        }

        df.load_column("F5", std::move(F), nan_policy::dont_pad_with_nans);
        df.load_column("c5", std::move(c), nan_policy::dont_pad_with_nans);

        DivergenceVisitor<A3>   div;

        df.single_act_visit<A3, A3>("F5", "c5", div);

        const auto &r = div.get_result();

        assert(r.size() == 5);
        for (const double v : r)
            assert(std::abs(v - 3.0) < 1e-9);
    }

    // 1-D non-uniform
    //
    {
        std::vector<double> F = { 0.0, 1.0, 27.0, 216.0 };
        std::vector<double> c = { 0.0, 1.0, 3.0, 6.0 };

        df.load_column("F6", std::move(F), nan_policy::dont_pad_with_nans);
        df.load_column("c6", std::move(c), nan_policy::dont_pad_with_nans);

        DivergenceVisitor<double>   div;

        df.single_act_visit<double, double>("F6", "c6", div);

        const auto  &r = div.get_result();

        assert(r.size() == 4);
        assert(std::abs(r[0] -  1.0) < 1e-9);
        assert(std::abs(r[1] -  9.0) < 1e-9);
        assert(std::abs(r[2] - 43.0) < 1e-9);
        assert(std::abs(r[3] - 63.0) < 1e-9);
    }

    // 2-D solenoidal
    //
    {
        using A2 = std::array<double, 2>;

        std::vector<A2> F, c;

        for (double v { 0.0 }; v <= 4.0; v += 1.0)  {
            F.push_back({ -v,  v });  // F = (−y, x)
            c.push_back({ v,  v });  // coord = (x, y) = (v, v) on diagonal
        }

        df.load_column("F7", std::move(F), nan_policy::dont_pad_with_nans);
        df.load_column("c7", std::move(c), nan_policy::dont_pad_with_nans);

        DivergenceVisitor<A2>   div;

        df.single_act_visit<A2, A2>("F7", "c7", div);

        assert(div.get_result().size() == 5);
        for (const double v : div.get_result())
            assert(std::abs(v) < 1e-12);
    }

    // Integer type
    //
    {
        std::vector<int>    F   = { 0, 1, 4, 9, -16 };  // x²
        std::vector<int>    c   = { 0, 1, 2, 3, 4 };

        df.load_column("F7", std::move(F), nan_policy::dont_pad_with_nans);
        df.load_column("c7", std::move(c), nan_policy::dont_pad_with_nans);

        DivergenceVisitor<int>  div;

        df.single_act_visit<int, int>("F7", "c7", div);

        const auto  &r = div.get_result();

        assert(r.size() == 5);
        assert(r[0] == 1);
        assert(r[1] == 2);
        assert(r[2] == 4);
        assert(r[3] == -10);
        assert(r[4] == -25);
    }
}

// -----------------------------------------------------------------------------

static void test_GradientVisitor()  {

    std::cout << "\nTesting GradientVisitor{ } ..." << std::endl;

    using MyDataFrame = StdDataFrame<unsigned long>;

    MyDataFrame                 df;
    std::vector<unsigned long>  idx = {
        0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19,
        20, 21, 22
    };

    df.load_index(std::move(idx));

    // 1-D quadratic
    //
    {
        std::vector<double> phi = { 0.0, 1.0, 4.0, 9.0, 16.0 };
        std::vector<double> c = { 0.0, 1.0, 2.0, 3.0,  4.0 };

        df.load_column("phi1", std::move(phi), nan_policy::dont_pad_with_nans);
        df.load_column("c1", std::move(c), nan_policy::dont_pad_with_nans);

        grad_v<double>  grad;

        df.single_act_visit<double, double>("phi1", "c1", grad);

        const auto  &r = grad.get_result();

        assert(r.size() == 5);
        assert(std::abs(r[0] - 1.0) < 1e-9);  // forward FD
        assert(std::abs(r[1] - 2.0) < 1e-9);  // central
        assert(std::abs(r[2] - 4.0) < 1e-9);
        assert(std::abs(r[3] - 6.0) < 1e-9);
        assert(std::abs(r[4] - 7.0) < 1e-9);  // backward FD
    }

    // 2-D symmetric components
    //
    {
        using A2 = std::array<double, 2>;

        std::vector<double> phi = { 4.0, 5.0, 8.0, 13.0, 20.0 };
        std::vector<A2>     c;

        for (double v { 0 }; v <= 4.0; v += 1.0)
            c.push_back({ v, 1.0 });   // x2 = 1 fixed

        df.load_column("phi2", std::move(phi), nan_policy::dont_pad_with_nans);
        df.load_column("c2", std::move(c), nan_policy::dont_pad_with_nans);

        grad_v<A2>  grad;

        df.single_act_visit<double, A2>("phi2", "c2", grad);

        const auto  &r = grad.get_result();

        assert(r.size() == 5);

        // dphi/dx1 at interior rows: same as 1-D x^2 derivative
        //
        assert(std::abs(r[1][0] - 2.0) < 1e-9);
        assert(std::abs(r[2][0] - 4.0) < 1e-9);
        assert(std::abs(r[3][0] - 6.0) < 1e-9);

        // dphi/dx2: x₂ is constant (all 0) -> denominator = 0 -> 0
        //
        for (std::size_t i = 0; i < 5; ++i)
            assert(std::abs(r[i][1]) < 1e-12);

        // key distinction: components are wildly different (quadratic vs 0)
        // — impossible for DivergenceVisitor which collapses to a scalar
        //
        assert(r[2][0] != r[2][1]);
    }

    // 2-D symmetric components - only x2 changes
    //
    {
        using A2 = std::array<double, 2>;

        std::vector<double> phi = { 4.0, 5.0, 8.0, 13.0, 20.0 };
        std::vector<A2>     c;

        for (double v { 0 }; v <= 4.0; v += 1.0)
            c.push_back({ 2.0,v });   // x1 = 2 fixed

        df.load_column("phi3", std::move(phi), nan_policy::dont_pad_with_nans);
        df.load_column("c3", std::move(c), nan_policy::dont_pad_with_nans);

        grad_v<A2>  grad;

        df.single_act_visit<double, A2>("phi3", "c3", grad);

        const auto  &r = grad.get_result();

        // dphi/dx1: x1 = 2 constant -> denominator = 0 -> 0
        //
        assert(r.size() == 5);
        for (std::size_t i = 0; i < 5; ++i)
            assert(std::abs(r[i][0]) < 1e-12);

        assert(std::abs(r[1][1] - 2.0) < 1e-9);
        assert(std::abs(r[2][1] - 4.0) < 1e-9);
        assert(std::abs(r[3][1] - 6.0) < 1e-9);
    }

    // Gradient direction
    //
    {
        std::vector<double> phi = { 0.0, -1.0, -4.0, -9.0, -16.0 };
        std::vector<double> c = { 0.0, 1.0, 2.0, 3.0, 4.0 };

        df.load_column("phi4", std::move(phi), nan_policy::dont_pad_with_nans);
        df.load_column("c4", std::move(c), nan_policy::dont_pad_with_nans);

        grad_v<double>  grad;

        df.single_act_visit<double, double>("phi4", "c4", grad);

        const auto  &r = grad.get_result();

        assert(r.size() == 5);
        assert(std::abs(r[0] - (-1.0)) < 1e-9);
        assert(std::abs(r[1] - (-2.0)) < 1e-9);
        assert(std::abs(r[2] - (-4.0)) < 1e-9);
        assert(std::abs(r[3] - (-6.0)) < 1e-9);
        assert(std::abs(r[4] - (-7.0)) < 1e-9);
    }

    // 3-D three different components
    //
    {
        using A3 = std::array<double, 3>;

        std::vector<double> phi = { 0.0, 1.0, 4.0, 9.0, 16.0 };  // phi = x₁^2
        std::vector<A3>     c;

        for (double v { 0 }; v <= 4.0; v += 1.0)
            c.push_back({ v, 2.0 * v, 3.0 * v });

        df.load_column("phi5", std::move(phi), nan_policy::dont_pad_with_nans);
        df.load_column("c5", std::move(c), nan_policy::dont_pad_with_nans);

        grad_v<A3>  grad;

        df.single_act_visit<double, A3>("phi5", "c5", grad);

        const auto  &r = grad.get_result();

        // Central FD at i = 2: dphi = phi[3] − phi[1] = 9−1 = 8
        //   dx1 = 3−1 = 2  ->  component 0 = 8/2 = 4.0
        //   dx2 = 6−2 = 4  ->  component 1 = 8/4 = 2.0
        //   dx3 = 9−3 = 6  ->  component 2 = 8/6 ≈ 1.333
        //
        assert(std::abs(r[2][0] - 4.0) < 1e-9);
        assert(std::abs(r[2][1] - 2.0) < 1e-9);
        assert(std::abs(r[2][2] - 8.0/6.0) < 1e-9);

        // All three components are different — key test
        //
        assert(r[2][0] != r[2][1]);
        assert(r[2][1] != r[2][2]);
        assert(r[2][0] != r[2][2]);

        // Component 0 is always largest (denominator smallest)
        //
        assert(r[2][0] > r[2][1]);
        assert(r[2][1] > r[2][2]);

        // Central FD at i = 1: dphi = phi[2] − phi[0] = 4 − 0 = 4
        //   dx₁ = 2 − 0 = 2 -> 4/2 = 2
        //   dx₂ = 4 − 0 = 4 -> 4/4 = 1
        //   dx₃ = 6 − 0 = 6 -> 4/6 ≈ 0.667
        //
        assert(std::abs(r[1][0] - 2.0) < 1e-9);
        assert(std::abs(r[1][1] - 1.0) < 1e-9);
        assert(std::abs(r[1][2] - 4.0/6.0) < 1e-9);
    }

    // 1-D sinusoidal
    //
    {
        const std::size_t   n { 21 };
        const double        h { 0.1 };
        std::vector<double> phi(n), c(n);

        for (std::size_t i { 0 }; i < n; ++i)  {
            c[i] = i * h;
            phi[i] = std::sin(c[i]);
        }

        df.load_column("phi6", std::move(phi), nan_policy::dont_pad_with_nans);
        df.load_column("c6", std::move(c), nan_policy::dont_pad_with_nans);

        grad_v<double>  grad;

        df.single_act_visit<double, double>("phi6", "c6", grad);

        const auto  &r = grad.get_result();

        assert(r.size() == 21);

        // The error is bounded by h^2/6 ≈ 0.00167; use 0.002 for headroom.
        //
        for (std::size_t i { 1 }; i + 1 < n; ++i)  {
            const double    xi { i * h };
            const double    analytic { std::cos(xi) };

            assert(std::abs(r[i] - analytic) < 0.002);
        }

        // Boundary rows use one-sided FD → O(h) error, looser tolerance
        //
        assert(std::abs(r[0] - std::cos(0.0)) < 0.01);
        assert(std::abs(r[n - 1] - std::cos((n - 1) * h)) < 0.06);

        // Gradient is monotonically decreasing over [0, π/2] (cos decreasing)
        //
        for (std::size_t i { 2 }; i + 1 < n; ++i)
            assert(r[i] < r[i - 1] + 0.01);  // allow tiny rounding

    }

    // 3-D nonlinear
    //
    {
        using A3 = std::array<double, 3>;

        std::vector<double> phi = { 0.0, 1.0, 2.0, 3.0, 4.0 };
        std::vector<A3>     c;

        for (double v { 0 }; v <= 4.0; v += 1.0)
            c.push_back({ v, v * v, v * v * v });

        df.load_column("phi7", std::move(phi), nan_policy::dont_pad_with_nans);
        df.load_column("c7", std::move(c), nan_policy::dont_pad_with_nans);

        grad_v<A3>  grad;

        df.single_act_visit<double, A3>("phi7", "c7", grad);

        const auto  &r = grad.get_result();

        // At i = 2: dphi = 2, dx1 = 2, dx2 = 8, dx3 = 26
        //
        assert(std::abs(r[2][0] - 1.0) < 1e-9);
        assert(std::abs(r[2][1] - 0.25) < 1e-9);
        assert(std::abs(r[2][2] - 2.0/26.0) < 1e-9);

        // Component magnitudes span more than an order of magnitude
        //
        assert(r[2][0] > r[2][1] * 3.0);
        assert(r[2][1] > r[2][2] * 3.0);
    }
}

// -----------------------------------------------------------------------------

static void test_JacobianVisitor()  {

    std::cout << "\nTesting JacobianVisitor{ } ..." << std::endl;

    using MyDataFrame = StdDataFrame<unsigned long>;

    MyDataFrame                 df;
    std::vector<unsigned long>  idx = {
        0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19,
        20, 21, 22
    };

    df.load_index(std::move(idx));

    // 2x2 independent axes
    //
    {
        using A2 = std::array<double, 2>;

        std::vector<A2> F, C;

        for (double v { 0.0 }; v <= 4.0; v += 1.0)  {
            F.push_back({ v * v, 1.0 }); // F1 = x1^2, F2 = const
            C.push_back({ v, 1.0 });     // x1 varies, x2 constant
        }
        df.load_column("f1", std::move(F), nan_policy::dont_pad_with_nans);
        df.load_column("c1", std::move(C), nan_policy::dont_pad_with_nans);

        JacobianVisitor<A2> jac;

        df.single_act_visit<A2, A2>("f1", "c1", jac);

        const auto  &r { jac.get_result() };

        assert(r.size() == 5);

        // Interior rows i=1,2,3
        // J[0][0] = 2*x1
        //
        assert(std::abs(r[0](0, 0) - 1.0) < 1e-9);
        assert(std::abs(r[1](0, 0) - 2.0) < 1e-9);
        assert(std::abs(r[2](0, 0) - 4.0) < 1e-9);
        assert(std::abs(r[3](0, 0) - 6.0) < 1e-9);
        assert(std::abs(r[4](0, 0) - 7.0) < 1e-9);

        // J[0][1] = 0 (x2 constant across all rows -> denom 0)
        //
        for (std::size_t i { 0 }; i < 5; ++i)
            assert(std::abs(r[i](0, 1)) < 1e-12);

        // J[1][*] = 0 (F2 constant -> numerator 0 everywhere)
        //
        for (std::size_t i { 0 }; i < 5; ++i)  {
            assert(std::abs(r[i](1, 0)) < 1e-12);
            assert(std::abs(r[i](1, 1)) < 1e-12);
        }

        const auto  &t { jac.get_trace() };

        assert(t.size() == 5);
        assert(std::abs(t[0] - 1.0) < 1e-9);
        assert(std::abs(t[1] - 2.0) < 1e-9);
        assert(std::abs(t[2] - 4.0) < 1e-9);
        assert(std::abs(t[3] - 6.0) < 1e-9);
        assert(std::abs(t[4] - 7.0) < 1e-9);
    }

    // Rectangular 2x3
    //
    {
        using A2 = std::array<double, 2>;
        using A3 = std::array<double, 3>;

        std::vector<A2> F;
        std::vector<A3> C;

        for (double v { 0.0 }; v <= 4.0; v += 1.0)  {
            F.push_back({ v * v, v });
            C.push_back({ v, 2.0 * v, 3.0 * v });
        }
        df.load_column("f2", std::move(F), nan_policy::dont_pad_with_nans);
        df.load_column("c2", std::move(C), nan_policy::dont_pad_with_nans);

        JacobianVisitor<A2, A3> jac;

        df.single_act_visit<A2, A3>("f2", "c2", jac);

        const auto  &r { jac.get_result() };

        assert(r.size() == 5);
        assert(r[2].rows() == 2);  // m = 2 field rows
        assert(r[2].cols() == 3);  // n = 3 coord columns

        assert(std::abs(r[2](0, 0) - 4.0) < 1e-9);
        assert(std::abs(r[2](0, 1) - 2.0) < 1e-9);
        assert(std::abs(r[2](0, 2) - 8.0/6.0) < 1e-9);

        assert(std::abs(r[2](1, 0) - 1.0) < 1e-9);
        assert(std::abs(r[2](1, 1) - 0.5) < 1e-9);
        assert(std::abs(r[2](1, 2) - 2.0/6.0) < 1e-9);

        const auto  &t { jac.get_trace() };

        assert(t.size() == 5);
        assert(std::abs(t[0] - 1.5) < 1e-6);
        assert(std::abs(t[1] - 2.5) < 1e-6);
        assert(std::abs(t[2] - 4.5) < 1e-6);
        assert(std::abs(t[3] - 6.5) < 1e-6);
        assert(std::abs(t[4] - 7.5) < 1e-6);
    }

    // Trace matches Divergence
    //
    {
        using A2 = std::array<double, 2>;

        std::vector<A2> F, C;

        // F = (x1^2, x2^3), coord = (x1, x2) with independent nonlinear paths
        //
        for (double v { 0.0 }; v <= 4.0; v += 1.0)  {
            F.push_back({ v * v, v * v * v });
            C.push_back({ v, v + 0.5 });
        }
        df.load_column("f3", std::move(F), nan_policy::dont_pad_with_nans);
        df.load_column("c3", std::move(C), nan_policy::dont_pad_with_nans);

        JacobianVisitor<A2>     jac;
        DivergenceVisitor<A2>   div;

        df.single_act_visit<A2, A2>("f3", "c3", jac);
        df.single_act_visit<A2, A2>("f3", "c3", div);

        const auto  &j_trace { jac.get_trace() };
        const auto  &d_result { div.get_result() };

        assert(j_trace.size() == d_result.size());
        for (std::size_t i { 0 }; i < j_trace.size(); ++i)
            assert(std::abs(j_trace[i] - d_result[i]) < 1e-9);
    }

    // M1 matches Gradient
    //
    {
        using A1 = std::array<double, 1>;
        using A2 = std::array<double, 2>;

        std::vector<A1>     F;
        std::vector<A2>     C;
        std::vector<double> phi =
            { 0.0, 1.0, 4.0, 9.0, 16.0 };  // scalar phi=x1^2

        for (double v { 0.0 }; v <= 4.0; v += 1.0)  {
            F.push_back({ v * v });
            C.push_back({ v, 2.0 * v });
        }
        df.load_column("f4", std::move(F), nan_policy::dont_pad_with_nans);
        df.load_column("c4", std::move(C), nan_policy::dont_pad_with_nans);
        df.load_column("phi", std::move(phi), nan_policy::dont_pad_with_nans);

        JacobianVisitor<A1, A2> jac;
        GradientVisitor<A2>     grad;

        df.single_act_visit<A1, A2>("f4", "c4", jac);
        df.single_act_visit<double, A2>("phi", "c4", grad);

        const auto  &j_result { jac.get_result() };
        const auto  &g_result { grad.get_result() };

        assert(j_result.size() == g_result.size());
        for (std::size_t i { 0 }; i < j_result.size(); ++i)  {
            assert(j_result[i].rows() == 1);  // single field row
            assert(j_result[i].cols() == 2);   // 2 coordinate columns
            assert(std::abs(j_result[i](0, 0) - g_result[i][0]) < 1e-9);
            assert(std::abs(j_result[i](0, 1) - g_result[i][1]) < 1e-9);
        }
    }

    // 3x3 indentity Jacobian
    //
    {
        using A3 = std::array<double, 3>;

        std::vector<A3> F, C;

        for (double v { 0.0 }; v <= 4.0; v += 1.0)  {
            F.push_back({ v, v, v });
            C.push_back({ v, v, v });
        }
        df.load_column("f5", std::move(F), nan_policy::dont_pad_with_nans);
        df.load_column("c5", std::move(C), nan_policy::dont_pad_with_nans);

        JacobianVisitor<A3> jac;

        df.single_act_visit<A3, A3>("f5", "c5", jac);

        const auto  &r { jac.get_result() };

        // With F=X=(v,v,v), the numerator and denominator are identical for
        // every (p,q) pair, so EVERY entry J[p][q] = 1.0 at interior rows
        // (both dF and dX are the same for all p,q since F and X track
        // exactly).
        //
        for (std::size_t i { 1 }; i + 1 < 5; ++i)
            for (std::size_t p { 0 }; p < 3; ++p)
                for (std::size_t q { 0 }; q < 3; ++q)
                    assert(std::abs(r[i](p, q) - 1.0) < 1e-9);

        // Trace at interior rows = 3 (sum of 3 diagonal 1's)
        //
        const auto  &tr { jac.get_trace() };

        for (std::size_t i { 1 }; (i + 1) < 5; ++i)
            assert(std::abs(tr[i] - 3.0) < 1e-9);
    }

    // Trace rectangular
    //
    {
        using A2 = std::array<double, 2>;
        using A3 = std::array<double, 3>;

        std::vector<A2> F;
        std::vector<A3> C;

        for (double v { 0.0 }; v <= 4.0; v += 1.0)  {
            F.push_back({ v * v, v });
            C.push_back({ v, 2.0 * v, 3.0 * v });
        }
        df.load_column("f6", std::move(F), nan_policy::dont_pad_with_nans);
        df.load_column("c6", std::move(C), nan_policy::dont_pad_with_nans);

        JacobianVisitor<A2, A3> jac;

        df.single_act_visit<A2, A3>("f6", "c6", jac);

        const auto  &r { jac.get_result() };
        const auto  &tr { jac.get_trace() };

        // At i=2: J(0, 0)=4.0, J(1, 1)=0.5 (from test_rectangular_2x3)
        // trace = J(0, 0) + J(1, 1) = 4.5  (min(2,3)=2 diagonal entries only)
        //
        assert(std::abs(tr[2] - (r[2](0, 0) + r[2](1, 1))) < 1e-12);
        assert(std::abs(tr[2] - 4.5) < 1e-9);
    }
}

// -----------------------------------------------------------------------------

static void test_LaplacianVisitor()  {

    std::cout << "\nTesting LaplacianVisitor{ } ..." << std::endl;

    using MyDataFrame = StdDataFrame<unsigned long>;

    MyDataFrame                 df;
    std::vector<unsigned long>  idx = {
        0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19,
        20, 21, 22
    };

    df.load_index(std::move(idx));

    // 1-D quadratic exact everywhere
    //
    {
        std::vector<double> phi = { 0.0, 1.0, 4.0, 9.0, 16.0 };
        std::vector<double> c = { 0.0, 1.0, 2.0, 3.0,  4.0 };

        df.load_column("phi1", std::move(phi), nan_policy::dont_pad_with_nans);
        df.load_column("c1", std::move(c), nan_policy::dont_pad_with_nans);

        LaplacianVisitor<double>    lap;

        df.single_act_visit<double, double>("phi1", "c1", lap);

        const auto  &r { lap.get_result() };

        // Every row, including the two boundaries, equals exactly 2.0
        //
        assert(r.size() == 5);
        for (const double v : r)
            assert(std::abs(v - 2.0) < 1e-9);
    }

    // 1-D cubic
    //
    {
        std::vector<double> phi = { 0.0, 1.0, 8.0, 27.0, 64.0 };  // x^3
        std::vector<double> c = { 0.0, 1.0, 2.0,  3.0,  4.0 };

        df.load_column("phi2", std::move(phi), nan_policy::dont_pad_with_nans);
        df.load_column("c2", std::move(c), nan_policy::dont_pad_with_nans);

        LaplacianVisitor<double>    lap;

        df.single_act_visit<double, double>("phi2", "c2", lap);

        const auto  &r { lap.get_result() };

        assert(r.size() == 5);

        // Central FD for x^3 on a uniform grid gives exactly 6x at interior
        // rows (well-known identity: central second difference of a cubic on a
        // uniform grid has zero truncation error because the cubic term's
        // contribution to the 3-point formula cancels exactly)
        //
        assert(std::abs(r[1] - 6.0) < 1e-9);   // 6*1
        assert(std::abs(r[2] - 12.0) < 1e-9);  // 6*2
        assert(std::abs(r[3] - 18.0) < 1e-9);  // 6*3

        // Boundary rows use the (0,1,2) / (2,3,4) trios and give the same
        // constant-quadratic-fit value as the neighbouring central estimate
        // at the corresponding trio (since a cubic isn't exactly quadratic,
        // this need not equal 6x exactly at the boundary index itself).
        //
        assert(std::isfinite(r[0]));  // 6
        assert(std::isfinite(r[4]));  // 18
    }

    // 1-D sinusoidal
    //
    {
        const std::size_t   n = 21;
        const double        h = 0.1;
        std::vector<double> phi(n);
        std::vector<double> c(n);

        for (std::size_t i = 0; i < n; ++i)  {
            c[i] = i * h;
            phi[i] = std::sin(c[i]);
        }

        df.load_column("phi3", std::move(phi), nan_policy::dont_pad_with_nans);
        df.load_column("c3", std::move(c), nan_policy::dont_pad_with_nans);

        LaplacianVisitor<double>    lap;

        df.single_act_visit<double, double>("phi3", "c3", lap);

        const auto  &r { lap.get_result() };

        assert(r.size() == n);

        // Central 3-point 2nd-derivative truncation error ~ h^2/12 * |phi''''|
        // For sin, |phi''''| <= 1, h=0.1 -> error bound ~ 0.1^2/12 ≈ 0.00083
        //
        for (std::size_t i = 1; i + 1 < n; ++i)  {
            const double    ci { i * h };
            const double    analytic { -std::sin(ci) };

            assert(std::abs(r[i] - analytic) < 0.002);
        }
    }

    // 3-D linear
    //
    {
        using A3 = std::array<double, 3>;

        std::vector<double> phi;
        std::vector<A3>     c;

        for (double v = 0.0; v <= 4.0; v += 1.0)  {
            phi.push_back(v * v);
            c.push_back({ v, 2.0 * v, 3.0 * v });
        }

        df.load_column("phi4", std::move(phi), nan_policy::dont_pad_with_nans);
        df.load_column("c4", std::move(c), nan_policy::dont_pad_with_nans);

        LaplacianVisitor<A3>    lap;

        df.single_act_visit<double, A3>("phi4", "c4", lap);

        const auto      &r { lap.get_result() };
        const double    expected { 2.0 + 2.0 / 4.0 + 2.0 / 9.0 };

        // This should be exactly at every row (including boundaries) since phi
        // is exactly quadratic in the row parameter.
        //
        assert(r.size() == 5);
        for (const double v : r)
            assert(std::abs(v - expected) < 1e-9);
    }

    // 2-D isolate quadratic axis
    //
    {
        using A2 = std::array<double, 2>;

        std::vector<double> phi = { 4.0, 5.0, 8.0, 13.0, 20.0 };  // x1^2+4
        std::vector<A2>     c;

        for (double v = 0.0; v <= 4.0; v += 1.0)
            c.push_back({ v, 1.0 });  // x2 fixed

        df.load_column("phi4", std::move(phi), nan_policy::dont_pad_with_nans);
        df.load_column("c4", std::move(c), nan_policy::dont_pad_with_nans);

        LaplacianVisitor<A2>    lap;

        df.single_act_visit<double, A2>("phi4", "c4", lap);

        const auto  &r { lap.get_result() };

        // The only nonzero contribution is from x1 (curvature 2); x2's
        // constant-spacing contribution is 0 via the h1==0 / h2==0 guard.
        //
        assert(r.size() == 5);
        for (const double v : r)
            assert(std::abs(v - 2.0) < 1e-9);
    }

    // Laplacian beats chained gradient divergence
    //
    {
        std::vector<double> phi = { 0.0, 1.0, 4.0, 9.0, 16.0 };
        std::vector<double> c = { 0.0, 1.0, 2.0, 3.0,  4.0 };

        df.load_column("phi5", std::move(phi), nan_policy::dont_pad_with_nans);
        df.load_column("c5", std::move(c), nan_policy::dont_pad_with_nans);

        LaplacianVisitor<double>    lap;
        GradientVisitor<double>     grad;
        DivergenceVisitor<double>   div;

        df.single_act_visit<double, double>("phi5", "c5", lap);
        df.single_act_visit<double, double>("phi5", "c5", grad);

        const auto  &lr { lap.get_result() };
        const auto  &gr { grad.get_result() };

        df.load_column("dphidx", gr, nan_policy::dont_pad_with_nans);
        df.single_act_visit<double, double>("dphidx", "c5", div);

        const auto  &dr { div.get_result() };

        // Chained Gradient -> Divergence (the old two-pass approach)
        //
        for (const double v : lr)
            assert(std::abs(v - 2.0) < 1e-9);  // exact everywhere

        // The chained approach is not exact at i=1 and i=3 (boundary bias
        // compounds), unlike LaplacianVisitor
        //
        assert(std::abs(dr[1] - 1.5) < 1e-9);  // biased, not 2.0
        assert(std::abs(dr[3] - 1.5) < 1e-9);  // biased, not 2.0
        assert(std::abs(dr[2] - 2.0) < 1e-9);  // only the centre matches

        // LaplacianVisitor at those same rows is exact
        //
        assert(std::abs(lr[1] - 2.0) < 1e-9);
        assert(std::abs(lr[3] - 2.0) < 1e-9);
    }
}

// -----------------------------------------------------------------------------

static void test_remove_data_by_isof()  {

    std::cout << "\nTesting remove_data_by_isof( ) ..." << std::endl;

    using MyStdDataFrame = StdDataFrame<unsigned long>;
    using StrDataFrame = StdDataFrame<std::string>;

    constexpr std::size_t   item_cnt = 1024;
    MyStdDataFrame          df;

    df.load_index(MyStdDataFrame::gen_sequence_index(0, item_cnt, 1));

    std::vector<double>   sine_col;

    sine_col.reserve(item_cnt);

    // 35 items will be affected
    //
    for (std::size_t i = 0; i < item_cnt; ++i)  {
        sine_col.push_back(std::sin(2.0 * M_PI * i / 20.0)); // Base sine wave
        if (i % 30 == 0)  sine_col.back() += 2.0;  // Inject anomalies
    }
    df.load_column("sine col", std::move(sine_col));

    MyStdDataFrame  df2 = df;

    auto    lbd =
        [](const unsigned long &, const double &) -> bool { return (true); };
    auto    view =
        df2.get_view_by_sel<double, decltype(lbd), double>("sine col", lbd);

    assert((df.get_column<double>("sine col").size() == 1024));
    assert((view.get_column<double>("sine col").size() == 1024));

    df.remove_data_by_isof<double, double>("sine col", 1000, 50, 0.6);
    assert((df.get_column<double>("sine col").size() == (1024 - 153)));

    view.remove_data_by_isof<double, double>("sine col", 1000, 50, 0.6);
    assert((view.get_column<double>("sine col").size() == (1024 - 153)));

    // Now do the same thing for IBM market data
    //
    StrDataFrame    ibm;

    try  {
        ibm.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
    ibm.get_column<double>("IBM_Close")[502] = 800.0;
    ibm.get_column<double>("IBM_Close")[1001] = 900.0;
    ibm.get_column<double>("IBM_Close")[2002] = 850.0;

    StrDataFrame    ibm2 = ibm;
    auto            ibm_lbd =
        [](const std::string &, const double &) -> bool { return (true); };
    auto            ibm_view =
        ibm2.get_view_by_sel<double, decltype(ibm_lbd), double, long>
            ("IBM_Open", ibm_lbd);

    ibm_view.get_column<double>("IBM_Close")[502] = 800.0;
    ibm_view.get_column<double>("IBM_Close")[1001] = 900.0;
    ibm_view.get_column<double>("IBM_Close")[2002] = 850.0;

    assert((ibm.get_column<double>("IBM_Open").size() == 5031));
    assert((ibm_view.get_column<double>("IBM_Open").size() == 5031));

    ibm.remove_data_by_isof<double, double, long>("IBM_Close", 1000, 50, 0.6);
    assert((ibm.get_column<double>("IBM_Open").size() == (5031 - 40)));

    ibm_view.remove_data_by_isof<double, double, long>(
                 "IBM_Close", 1000, 50, 0.6);
    assert((ibm_view.get_column<double>("IBM_Open").size() == (5031 - 40)));
}

// -----------------------------------------------------------------------------

static void test_read_chunked_data()  {

    std::cout << "\nTesting read_chunked_data( ) ..." << std::endl;

    using MyDataFrame = StdDataFrame<unsigned long>;

    // Build a reasonably sized DataFrame and write it out as csv2 ----
    //
    // deliberately not a multiple of any "nice" chunk size
    //
    const std::size_t           n { 10037 };
    std::vector<unsigned long>  idx(n);
    std::vector<double>         col_a(n);
    std::vector<int>            col_b(n);
    std::vector<std::string>    col_c(n);

    for (std::size_t i = 0; i < n; ++i)  {
        idx[i] = i;
        col_a[i] = double(i) * 1.5;
        col_b[i] = int(i) * 2;
        col_c[i] = "row_" + std::to_string(i);
    }

    MyDataFrame df;

    df.load_data(std::move(idx),
                 std::make_pair("col_a", col_a),
                 std::make_pair("col_b", col_b),
                 std::make_pair("col_c", col_c));

    std::filesystem::path   file_name { "./chunked_reader_test.csv2" };

    df.write<double, int, std::string>
        (file_name.string().c_str(), io_format::csv2);

    // Baseline: read the whole thing back in one shot
    //
    MyDataFrame whole;

    whole.read(file_name.string().c_str(), io_format::csv2);
    assert(whole.get_index().size() == n);

    //  Now read it back via ChunkedReader, in chunks
    //
    std::ifstream   stream(file_name.string().c_str());

    assert(stream.is_open());

    ChunkedReader<std::ifstream, MyDataFrame>   reader(stream, io_format::csv2);
    MyDataFrame                                 chunk;
    std::size_t                                 total_rows_seen { 0 };
    std::size_t                                 chunk_count { 0 };
    const std::size_t                           chunk_size { 777 };
    std::vector<unsigned long>                  reassembled_idx;
    std::vector<double>                         reassembled_a;
    std::vector<int>                            reassembled_b;
    std::vector<std::string>                    reassembled_c;

    while (reader.next_chunk(chunk, chunk_size))  {
        chunk_count += 1;

        const auto  &chunk_idx { chunk.get_index() };
        const auto  &chunk_a { chunk.get_column<double>("col_a") };
        const auto  &chunk_b { chunk.get_column<int>("col_b") };
        const auto  &chunk_c { chunk.get_column<std::string>("col_c") };


        // Every chunk except possibly the last should be exactly
        // chunk_size rows.
        //
        assert(! ((total_rows_seen + chunk_size) <= n &&
                     chunk_idx.size() != chunk_size));

        assert(chunk_idx.size() <= 777);
        assert(chunk_idx.size() == chunk_a.size());
        assert(chunk_idx.size() == chunk_b.size());
        assert(chunk_idx.size() == chunk_c.size());
        for (std::size_t i = 0; i < chunk_idx.size(); ++i)  {
            reassembled_idx.push_back(chunk_idx[i]);
            reassembled_a.push_back(chunk_a[i]);
            reassembled_b.push_back(chunk_b[i]);
            reassembled_c.push_back(chunk_c[i]);
        }

        total_rows_seen += chunk_idx.size();
    }

    assert(reader.is_eof());
    assert(total_rows_seen == n);
    assert(reassembled_idx.size() == n);

    // Verify the reassembled data matches the one-shot read exactly
    //
    const auto  &whole_idx { whole.get_index() };
    const auto  &whole_a { whole.get_column<double>("col_a") };
    const auto  &whole_b { whole.get_column<int>("col_b") };
    const auto  &whole_c { whole.get_column<std::string>("col_c") };

    for (std::size_t i = 0; i < n; ++i)  {
        assert(reassembled_idx[i] == whole_idx[i]);
        assert(reassembled_a[i] == whole_a[i]);
        assert(reassembled_b[i] == whole_b[i]);
        assert(reassembled_c[i] == whole_c[i]);
    }

    // Sanity check: a stream truly positioned mid-way through (no
    // rewinding) still works -- prove there's no "rescan from
    // beginning" happening internally by reading a small file
    //  entirely via tiny chunks and checking chunk_count > 1
    //
    {
        std::ifstream                               stream2 {
            file_name.string().c_str()
        };
        ChunkedReader<std::ifstream, MyDataFrame>   reader2 {
            stream2, io_format::csv2
        };
        MyDataFrame                                 small_chunk;
        std::size_t                                 small_chunk_count { 0 };
        std::size_t                                 small_total { 0 };

        while (reader2.next_chunk(small_chunk, 10))  {
            small_chunk_count += 1;
            small_total += small_chunk.get_index().size();
        }
        assert(small_total == n);
        assert(small_chunk_count == (n + 9) / 10);
    }

    // Sanity check: unsupported format throws
    //
    {
        bool    threw { false };

        try  {
            std::ifstream                               stream3 {
                file_name.string().c_str()
            };
            ChunkedReader<std::ifstream, MyDataFrame>   reader3 {
                stream3, io_format::csv
            };
        }
        catch (const NotImplemented &)  { threw = true; }
        assert(threw);
    }
    // std::filesystem::remove(file_name);
    std::remove(file_name.string().c_str());

    // Now the same battery of checks, but for io_format::binary
    //
    std::filesystem::path   bin_file_name { "./chunked_reader_test.hmdf" };

    df.write<double, int, std::string>
        (bin_file_name.string().c_str(), io_format::binary);

    MyDataFrame whole_bin;

    whole_bin.read(bin_file_name.string().c_str(), io_format::binary);
    assert(whole_bin.get_index().size() == n);

    std::ifstream   bin_stream {
        bin_file_name.string().c_str(), std::ios::binary
    };

    assert(bin_stream.is_open());

    ChunkedReader<std::ifstream, MyDataFrame>   bin_reader {
        bin_stream, io_format::binary
    };
    MyDataFrame                                 bin_chunk;
    std::size_t                                 bin_total_rows_seen { 0 };
    std::size_t                                 bin_chunk_count { 0 };
    std::vector<unsigned long>                  bin_reassembled_idx;
    std::vector<double>                         bin_reassembled_a;
    std::vector<int>                            bin_reassembled_b;
    std::vector<std::string>                    bin_reassembled_c;

    while (bin_reader.next_chunk(bin_chunk, chunk_size))  {
        bin_chunk_count += 1;

        const auto  &chunk_idx { bin_chunk.get_index() };
        const auto  &chunk_a { bin_chunk.get_column<double>("col_a") };
        const auto  &chunk_b { bin_chunk.get_column<int>("col_b") };
        const auto  &chunk_c { bin_chunk.get_column<std::string>("col_c") };

        if (bin_total_rows_seen + chunk_size <= n)
            assert(chunk_idx.size() == chunk_size);

        for (std::size_t i = 0; i < chunk_idx.size(); ++i)  {
            bin_reassembled_idx.push_back(chunk_idx[i]);
            bin_reassembled_a.push_back(chunk_a[i]);
            bin_reassembled_b.push_back(chunk_b[i]);
            bin_reassembled_c.push_back(chunk_c[i]);
        }

        bin_total_rows_seen += chunk_idx.size();
    }

    assert(bin_reader.is_eof());
    assert(bin_total_rows_seen == n);
    assert(bin_reassembled_idx.size() == n);

    for (std::size_t i = 0; i < n; ++i)  {
        assert(bin_reassembled_idx[i] == whole_idx[i]);
        assert(bin_reassembled_a[i] == whole_a[i]);
        assert(bin_reassembled_b[i] == whole_b[i]);
        assert(bin_reassembled_c[i] == whole_c[i]);
    }

    // Tiny-chunk-size sanity check for binary too.
    //
    {
        std::ifstream                               bin_stream2 {
            bin_file_name.string().c_str(), std::ios::binary
        };
        ChunkedReader<std::ifstream, MyDataFrame>   bin_reader2 {
            bin_stream2, io_format::binary
        };
        MyDataFrame                                 small_bin_chunk;
        std::size_t                                 small_bin_chunk_count { 0 };
        std::size_t                                 small_bin_total { 0 };

        while (bin_reader2.next_chunk(small_bin_chunk, 10))  {
            small_bin_chunk_count += 1;
            small_bin_total += small_bin_chunk.get_index().size();
        }
        assert(small_bin_total == n);
        assert(small_bin_chunk_count == (n + 9) / 10);
    }

    // A starting_row offset applied on the very first binary chunk too.
    //
    {
        std::ifstream  bin_stream3 {
            bin_file_name.string().c_str(), std::ios::binary
        };
        ReadParams     p;

        p.starting_row = 100;

        ChunkedReader<std::ifstream, MyDataFrame>   bin_reader3 {
            bin_stream3, io_format::binary, p
        };
        MyDataFrame                                 offset_chunk;

        assert(bin_reader3.next_chunk(offset_chunk, 50));
        assert(offset_chunk.get_index().size() == 50);
        assert(offset_chunk.get_index()[0] == whole_idx[100]);
        assert(offset_chunk.get_column<double>("col_a")[0] == whole_a[100]);
    }
    // std::filesystem::remove(bin_file_name);
    std::remove(bin_file_name.string().c_str());
}

// -----------------------------------------------------------------------------

static void test_streamed_write()  {

    std::cout << "\nTesting streamed_write( ) ..." << std::endl;

    using MyDataFrame = StdDataFrame<unsigned long>;

    auto    make_slice =
        [](const MyDataFrame &src,
           std::size_t begin,
           std::size_t count) -> MyDataFrame  {

            MyDataFrame out;
            const auto  &src_idx { src.get_index() };
            const auto  &src_a { src.get_column<double>("col_a") };
            const auto  &src_b { src.get_column<int>("col_b") };
            const auto  &src_c { src.get_column<std::string>("col_c") };

            std::vector<unsigned long>  idx;
            std::vector<double>         a;
            std::vector<int>            b;
            std::vector<std::string>    c;

            for (std::size_t i { begin };
                 i < (begin + count) && i < src_idx.size(); ++i) {
                idx.push_back(src_idx[i]);
                a.push_back(src_a[i]);
                b.push_back(src_b[i]);
                c.push_back(src_c[i]);
            }
            out.load_data(std::move(idx),
                          std::make_pair("col_a", a),
                          std::make_pair("col_b", b),
                          std::make_pair("col_c", c));
            return (out);
        };

    const std::size_t           n { 10037 };  // not a multiple of chunk_size
    std::vector<unsigned long>  idx(n);
    std::vector<double>         col_a(n);
    std::vector<int>            col_b(n);
    std::vector<std::string>    col_c(n);

    for (std::size_t i { 0 }; i < n; ++i)  {
        idx[i] = i;
        col_a[i] = double(i) * 1.5;
        col_b[i] = int(i) * 2;
        col_c[i] = "row_" + std::to_string(i);
    }

    MyDataFrame source;

    source.load_data(std::move(idx),
                     std::make_pair("col_a", col_a),
                     std::make_pair("col_b", col_b),
                     std::make_pair("col_c", col_c));

    const char          *out_file { "./stream_writer_test.csv2" };
    const std::size_t   chunk_size = 777;

    // Write the whole thing via StreamWriter, in chunks
    //
    {
        std::ofstream   ostream { out_file };

        assert(ostream.is_open());

        StreamWriter<std::ofstream, MyDataFrame>    writer {
            ostream, io_format::csv2
        };
        std::size_t                                 written { 0 };

        while (written < n)  {
            const std::size_t   this_chunk {
                std::min(chunk_size, n - written)
            };
            const MyDataFrame   slice {
                make_slice(source, written, this_chunk)
            };
            const bool          wrote {
                writer.write_chunk<double, int, std::string>(slice)
            };

            assert(wrote);
            written += this_chunk;
        }
        writer.close();
    }

    // Baseline: what a single-shot write() would have produced
    //
    const char  *baseline_file { "./stream_writer_baseline.csv2" };

    source.write<double, int, std::string>(baseline_file, io_format::csv2);

    // Read both back whole and compare
    //
    MyDataFrame via_streamwriter;
    MyDataFrame via_baseline;

    via_streamwriter.read(out_file, io_format::csv2);
    via_baseline.read(baseline_file, io_format::csv2);

    assert(via_streamwriter.get_index().size() == n);
    assert(via_baseline.get_index().size() == n);

    const auto  &sw_idx { via_streamwriter.get_index() };
    const auto  &sw_a { via_streamwriter.get_column<double>("col_a") };
    const auto  &sw_b { via_streamwriter.get_column<int>("col_b") };
    const auto  &sw_c { via_streamwriter.get_column<std::string>("col_c") };
    const auto  &bl_idx { via_baseline.get_index() };
    const auto  &bl_a { via_baseline.get_column<double>("col_a") };
    const auto  &bl_b { via_baseline.get_column<int>("col_b") };
    const auto  &bl_c { via_baseline.get_column<std::string>("col_c") };

    for (std::size_t i { 0 }; i < n; ++i)  {
        assert(sw_idx[i] == bl_idx[i]);
        assert(sw_a[i] == bl_a[i]);
        assert(sw_b[i] == bl_b[i]);
        assert(sw_c[i] == bl_c[i]);
    }

    // Also read the StreamWriter's output back via ChunkedReader
    //
    {
        std::ifstream                               stream { out_file };
        ChunkedReader<std::ifstream, MyDataFrame>   reader {
            stream, io_format::csv2
        };
        MyDataFrame                                 chunk;
        std::size_t                                 total_rows_seen { 0 };
        std::size_t                                 chunk_count { 0 };

        while (reader.next_chunk(chunk, chunk_size))  {
            chunk_count += 1;

            const auto  &c_idx { chunk.get_index() };
            const auto  &c_a { chunk.get_column<double>("col_a") };
            const auto  &c_b { chunk.get_column<int>("col_b") };
            const auto  &c_c { chunk.get_column<std::string>("col_c") };

            for (std::size_t i { 0 }; i < c_idx.size(); ++i)  {
                const std::size_t   gi { total_rows_seen + i };

                assert(c_idx[i] == bl_idx[gi]);
                assert(c_a[i] == bl_a[gi]);
                assert(c_b[i] == bl_b[gi]);
                assert(c_c[i] == bl_c[gi]);
            }
            total_rows_seen += c_idx.size();
        }
        assert(reader.is_eof());
        assert(total_rows_seen == n);
    }

    // Sanity: file size independent of chunk size used to write it
    //
    {
        const char                                  *out_file2 {
            "./stream_writer_test_2.csv2"
        };
        std::ofstream                               ostream2 { out_file2 };
        StreamWriter<std::ofstream, MyDataFrame>    writer2 {
            ostream2, io_format::csv2
        };
        std::size_t                                 written { 0 };

        while (written < n)  {
            const std::size_t   this_chunk {
                std::min(size_t(37), n - written)
            };
            const MyDataFrame   slice {
                make_slice(source, written, this_chunk)
            };

            writer2.write_chunk<double, int, std::string>(slice);
            written += this_chunk;
        }
        writer2.close();

        MyDataFrame via_tiny;

        via_tiny.read(out_file2, io_format::csv2);
        assert(via_tiny.get_index().size() == n);

        const auto  &t_idx { via_tiny.get_index() };

        for (std::size_t i { 0 }; i < n; ++i)  assert(t_idx[i] == bl_idx[i]);
        std::remove(out_file2);
    }

    // Sanity: unsupported format throws
    //
    {
        bool        threw { false };
        const char  *out_file3 { "./stream_writer_unused.csv2" };

        try  {
            std::ofstream                               ostream3 { out_file3 };
            StreamWriter<std::ofstream, MyDataFrame>    writer3 {
                ostream3, io_format::binary
            };
        }
        catch (const NotImplemented &)  { threw = true; }
        assert(threw);
        std::remove(out_file3);
    }

    // Sanity: writing after close() throws
    //
    {
        const char                                  *out_file4 {
            "./stream_writer_closed_test.csv2"
        };
        std::ofstream                               ostream4 { out_file4 };
        StreamWriter<std::ofstream, MyDataFrame>    writer4 {
            ostream4, io_format::csv2
        };
        const MyDataFrame                           slice {
            make_slice(source, 0, 10)
        };

        writer4.write_chunk<double, int, std::string>(slice);
        writer4.close();

        bool    threw { false };

        try  { writer4.write_chunk<double, int, std::string>(slice); }
        catch (const DataFrameError &)  { threw = true; }
        assert(threw);
        std::remove(out_file4);
    }

    std::remove(baseline_file);
    std::remove(out_file);
}

// -----------------------------------------------------------------------------

static void test_StreamAppender()  {

    std::cout << "\nTesting StreamAppender{ } ..." << std::endl;

    using MyDataFrame = StdDataFrame<unsigned long>;

    // push_row(): basic correctness
    //
    {
        MyDataFrame                     df;
        StreamAppender<unsigned long>   appender { df };

        for (unsigned long i { 0 }; i < 500; ++i)  {
            appender.push_row(i,
                              std::make_pair("price", double(i) * 1.5),
                              std::make_pair("size", int(i)));
        }

        assert(appender.size() == 500);
        assert(df.get_index().size() == 500);

        const auto  &price { df.get_column<double>("price") };
        const auto  &size { df.get_column<int>("size") };

        for (unsigned long i { 0 }; i < 500; ++i)  {
            assert(price[i] == double(i) * 1.5);
            assert(size[i] == int(i));
        }
    }

    // push_chunk(): basic correctness
    //
    {
        MyDataFrame                     df;
        StreamAppender<unsigned long>   appender { df };

        for (unsigned long batch { 0 }; batch < 10; ++batch)  {
            std::vector<unsigned long>  idx;
            std::vector<double>         price;

            for (unsigned long i { 0 }; i < 50; ++i)  {
                const unsigned long gi { batch * 50 + i };

                idx.push_back(gi);
                price.push_back(double(gi) * 2.0);
            }

            MyDataFrame chunk;

            chunk.load_data(std::move(idx), std::make_pair("price", price));
            appender.push_chunk<MyDataFrame, double>(chunk);
        }

        assert(appender.size() == 500);

        const auto  &price { df.get_column<double>("price") };

        for (unsigned long i { 0 }; i < 500; ++i)
            assert(price[i] == double(i) * 2.0);
    }

    // Sliding window: eviction keeps roughly the last window_size
    //
    {
        MyDataFrame                     df;
        const long                      window { 100 };
        StreamAppender<unsigned long>   appender { df, window };

        for (unsigned long i { 0 }; i < 1000; ++i)
            appender.push_row(i, std::make_pair("v", double(i)));

        const auto  final_size { appender.size() };

        // With eviction_margin defaulting to 0, size should settle at
        // exactly window_size after the final push.
        //
        assert(final_size == window);

        const auto  &idx { df.get_index() };
        const auto  &v_col { df.get_column<double>("v") };

        // The surviving rows should be the most recent ones, in order.
        //
        assert(idx.front() == 1000 - window);
        assert(idx.back() == 999);
        for (std::size_t i { 0 }; i < idx.size(); ++i)
            assert(v_col[i] == double(idx[i]));
    }

    // Sliding window with an eviction margin: bounded but not exact
    //
    {
        MyDataFrame                     df;
        const long                      window { 100 };
        const long                      margin { 20 };
        StreamAppender<unsigned long>   appender { df, window, margin };

        for (unsigned long i { 0 }; i < 1000; ++i)
            appender.push_row(i, std::make_pair("v", double(i)));

        const auto  final_size { appender.size() };

        // Should never exceed window + margin, and should be at least
        // window (since we only trim back down to window, not below).
        //
        assert(long(final_size) >= window);
        assert(long(final_size) <= window + margin);
    }

    // with_lock(): read access, including a visitor
    //
    {
        MyDataFrame                     df;
        StreamAppender<unsigned long>   appender { df };

        for (unsigned long i { 1 }; i <= 10; ++i)
            appender.push_row(i, std::make_pair("v", double(i)));

        const double    sum {
            appender.with_lock([](MyDataFrame &d) -> double  {
                double      total { 0.0 };
                const auto  &v_col { d.get_column<double>("v")};

                for (const auto &x : v_col)  total += x;
                return (total);
            })
        };

        assert(sum == 55.0);  // 1 + 2 + ... + 10
    }

    // Real concurrency: one thread pushes while another reads
    //
    {
        MyDataFrame                     df;
        StreamAppender<unsigned long>   appender { df, 5000L };
        std::atomic<bool>               stop { false };
        std::atomic<std::size_t>        reads_done { 0 };
        std::atomic<bool>               saw_inconsistency { false };

        // That is how you set the lock. The lock is a static member of
        // MyDataFrame, shared by every MyDataFrame in the process. It must
        // not be left pointing at this local variable after this block, so
        // it is reset to nullptr below, once both threads are done.
        //
        SpinLock    lock;

        MyDataFrame::set_lock(&lock);

        std::thread writer([&]()  {
            for (unsigned long i { 0 }; i < 20000; ++i)
                appender.push_row(i, std::make_pair("v", double(i)));
            stop = true;
        });
        std::thread reader([&]()  {
            while (! stop.load())  {
                appender.with_lock([&](MyDataFrame &d) -> void  {
                    // The writer creates column "v" with its first
                    // push_row(). This thread can get the lock before that
                    // happens, in which case there is nothing to read yet.
                    //
                    if (! d.has_column("v"))  return;

                    const auto  &idx { d.get_index() };
                    const auto  &v_col { d.get_column<double>("v") };

                    // Whatever we see, it must be internally consistent:
                    // same length, and v_col[i] == double(idx[i]) for every
                    // row actually present right now.
                    //
                    if (idx.size() != v_col.size())
                        saw_inconsistency = true;
                    for (std::size_t i { 0 }; i < idx.size(); ++i)
                        if (v_col[i] != double(idx[i]))
                            saw_inconsistency = true;
                });
                reads_done.fetch_add(1);
            }
        });

        writer.join();
        reader.join();

        // Both threads are done. Unregister the lock before it goes out of
        // scope. Otherwise every later MyDataFrame operation that takes the
        // lock (load_data(), for one) would lock a destroyed SpinLock in a
        // dead stack frame.
        //
        MyDataFrame::remove_lock();

        assert(! saw_inconsistency.load());
        assert(appender.size() > 0);
    }
}

// -----------------------------------------------------------------------------

static void test_parallel_sort()  {

    std::cout << "\nTesting parallel_sort( ) ..." << std::endl;

    constexpr std::size_t   N { 500'009 };
    std::vector<int>        data(N);

    std::srand(123);
    for (int &item : data)  item = std::rand();

    // Let's make it so it has a lot of duplicates
    //
    for (std::size_t i { 0 }; i < 1000; ++i)  {
        data[std::rand() % N] = 1000;
    }

    ThreadPool  tp { 6 };  // 6 threads

    tp.parallel_sort(data.begin(), data.end());
    // std::sort(data.begin(), data.end());

    for (std::size_t i { 1 }; i < N; ++i)
        assert(data[i - 1] <= data[i]);
}

// -----------------------------------------------------------------------------

static void test_StochasticOscillatorVisitor()  {

    std::cout << "\nTesting StochasticOscillatorVisitor{ } ..." << std::endl;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    stoch_v<double, std::string>    stoch;

    df.single_act_visit<double, double, double>
        ("IBM_Low", "IBM_High", "IBM_Close", stoch);

    // Result is %K, which is the same as get_pct_k()
    //
    assert(stoch.get_result().size() == 5031);
    assert(std::isnan(stoch.get_result()[0]));
    assert(std::isnan(stoch.get_result()[12]));
    assert(std::abs(stoch.get_result()[13] - 95.8763) < 0.0001);
    assert(std::abs(stoch.get_result()[16] - 65.1961) < 0.0001);
    assert(std::abs(stoch.get_result()[23] - 89.0) < 0.001);
    assert(std::abs(stoch.get_result()[25] - 7.0) < 0.001);
    assert(std::abs(stoch.get_result()[30] - 12.4444) < 0.0001);
    assert(std::abs(stoch.get_result()[5022] - 2.84034) < 0.00001);
    assert(std::abs(stoch.get_result()[5029] - 13.3901) < 0.0001);
    assert(std::abs(stoch.get_result()[5030] - 26.7849) < 0.0001);

    assert(stoch.get_pct_k().size() == 5031);
    assert(std::isnan(stoch.get_pct_k()[0]));
    assert(std::isnan(stoch.get_pct_k()[12]));
    assert(std::abs(stoch.get_pct_k()[13] - 95.8763) < 0.0001);
    assert(std::abs(stoch.get_pct_k()[16] - 65.1961) < 0.0001);
    assert(std::abs(stoch.get_pct_k()[23] - 89.0) < 0.001);
    assert(std::abs(stoch.get_pct_k()[25] - 7.0) < 0.001);
    assert(std::abs(stoch.get_pct_k()[30] - 12.4444) < 0.0001);
    assert(std::abs(stoch.get_pct_k()[5022] - 2.84034) < 0.00001);
    assert(std::abs(stoch.get_pct_k()[5029] - 13.3901) < 0.0001);
    assert(std::abs(stoch.get_pct_k()[5030] - 26.7849) < 0.0001);

    assert(stoch.get_pct_d().size() == 5031);
    assert(std::isnan(stoch.get_pct_d()[0]));
    assert(std::isnan(stoch.get_pct_d()[14]));
    assert(std::abs(stoch.get_pct_d()[15] - 67.9065) < 0.0001);
    assert(std::abs(stoch.get_pct_d()[16] - 57.6797) < 0.0001);
    assert(std::abs(stoch.get_pct_d()[23] - 56.9627) < 0.0001);
    assert(std::abs(stoch.get_pct_d()[25] - 44.0) < 0.001);
    assert(std::abs(stoch.get_pct_d()[30] - 9.81481) < 0.00001);
    assert(std::abs(stoch.get_pct_d()[5022] - 28.5447) < 0.0001);
    assert(std::abs(stoch.get_pct_d()[5029] - 6.09002) < 0.00001);
    assert(std::abs(stoch.get_pct_d()[5030] - 14.3247) < 0.0001);
}

// -----------------------------------------------------------------------------

static void test_MoneyFlowIndexVisitor()  {

    std::cout << "\nTesting MoneyFlowIndexVisitor{ } ..." << std::endl;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    mfi_v<double, std::string>  mfi;

    df.single_act_visit<double, double, double, long>
        ("IBM_Low", "IBM_High", "IBM_Adj_Close", "IBM_Volume", mfi);

    assert(mfi.get_result().size() == 5031);
    assert(std::isnan(mfi.get_result()[0]));
    assert(std::isnan(mfi.get_result()[13]));
    assert(std::abs(mfi.get_result()[14] - 53.2331) < 0.0001);
    assert(std::abs(mfi.get_result()[16] - 43.7236) < 0.0001);
    assert(std::abs(mfi.get_result()[23] - 46.3373) < 0.0001);
    assert(std::abs(mfi.get_result()[25] - 41.575) < 0.001);
    assert(std::abs(mfi.get_result()[30] - 28.458) < 0.001);
    assert(std::abs(mfi.get_result()[5022] - 51.9539) < 0.0001);
    assert(std::abs(mfi.get_result()[5029] - 26.7108) < 0.0001);
    assert(std::abs(mfi.get_result()[5030] - 33.2447) < 0.0001);
}

// -----------------------------------------------------------------------------

static void test_AroonVisitor()  {

    std::cout << "\nTesting AroonVisitor{ } ..." << std::endl;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    AroonVisitor<double, std::string>   aroon;

    df.single_act_visit<double, double>("IBM_Low", "IBM_High", aroon);

    // Same as calling get_aroon_up()
    //
    assert(aroon.get_result().size() == 5031);
    assert(std::isnan(aroon.get_result()[0]));
    assert(std::isnan(aroon.get_result()[24]));
    assert(std::abs(aroon.get_result()[25] - 92.0) < 0.001);
    assert(std::abs(aroon.get_result()[30] - 72.0) < 0.001);
    assert(std::abs(aroon.get_result()[40] - 32.0) < 0.001);
    assert(std::abs(aroon.get_result()[51] - 68.0) < 0.001);
    assert(std::abs(aroon.get_result()[101] - 0.0) < 0.001);
    assert(std::abs(aroon.get_result()[5022] - 68.0) < 0.001);
    assert(std::abs(aroon.get_result()[5029] - 40.0) < 0.001);
    assert(std::abs(aroon.get_result()[5030] - 36.0) < 0.001);

    assert(std::isnan(aroon.get_aroon_down()[0]));
    assert(std::isnan(aroon.get_aroon_down()[24]));
    assert(std::abs(aroon.get_aroon_down()[25] - 32.0) < 0.001);
    assert(std::abs(aroon.get_aroon_down()[30] - 96.0) < 0.001);
    assert(std::abs(aroon.get_aroon_down()[40] - 80.0) < 0.001);
    assert(std::abs(aroon.get_aroon_down()[51] - 36.0) < 0.001);
    assert(std::abs(aroon.get_aroon_down()[101] - 80.0) < 0.001);
    assert(std::abs(aroon.get_aroon_down()[5022] - 28.0) < 0.001);
    assert(std::abs(aroon.get_aroon_down()[5029] - 96.0) < 0.001);
    assert(std::abs(aroon.get_aroon_down()[5030] - 92.0) < 0.001);

    assert(std::isnan(aroon.get_aroon_oscillator()[0]));
    assert(std::isnan(aroon.get_aroon_oscillator()[24]));
    assert(std::abs(aroon.get_aroon_oscillator()[25] - 60.0) < 0.001);
    assert(std::abs(aroon.get_aroon_oscillator()[30] - -24.0) < 0.001);
    assert(std::abs(aroon.get_aroon_oscillator()[40] - -48.0) < 0.001);
    assert(std::abs(aroon.get_aroon_oscillator()[51] - 32.0) < 0.001);
    assert(std::abs(aroon.get_aroon_oscillator()[101] - -80.0) < 0.001);
    assert(std::abs(aroon.get_aroon_oscillator()[5022] - 40.0) < 0.001);
    assert(std::abs(aroon.get_aroon_oscillator()[5029] - -56.0) < 0.001);
    assert(std::abs(aroon.get_aroon_oscillator()[5030] - -56.0) < 0.001);
}

// -----------------------------------------------------------------------------

static void test_DonchianChannelsVisitor()  {

    std::cout << "\nTesting DonchianChannelsVisitor{ } ..." << std::endl;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    donchian_v<double, std::string> donc;

    df.single_act_visit<double, double>("IBM_Low", "IBM_High", donc);

    // Same as calling get_upper_band()
    //
    assert(donc.get_result().size() == 5031);
    assert(std::isnan(donc.get_result()[0]));
    assert(std::isnan(donc.get_result()[18]));
    assert(std::abs(donc.get_result()[19] - 104.375) < 0.001);
    assert(std::abs(donc.get_result()[30] - 104.75) < 0.001);
    assert(std::abs(donc.get_result()[40] - 104.75) < 0.001);
    assert(std::abs(donc.get_result()[51] - 99.75) < 0.001);
    assert(std::abs(donc.get_result()[101] - 108.4) < 0.001);
    assert(std::abs(donc.get_result()[5022] - 135.5) < 0.001);
    assert(std::abs(donc.get_result()[5029] - 135.5) < 0.001);
    assert(std::abs(donc.get_result()[5030] - 135.5) < 0.001);

    assert(donc.get_lower_band().size() == 5031);
    assert(std::isnan(donc.get_lower_band()[0]));
    assert(std::isnan(donc.get_lower_band()[18]));
    assert(std::abs(donc.get_lower_band()[19] - 91.625) < 0.001);
    assert(std::abs(donc.get_lower_band()[30] - 90.6875) < 0.0001);
    assert(std::abs(donc.get_lower_band()[40] - 80.0625) < 0.0001);
    assert(std::abs(donc.get_lower_band()[51] - 80.0625) < 0.0001);
    assert(std::abs(donc.get_lower_band()[101] - 87.65) < 0.001);
    assert(std::abs(donc.get_lower_band()[5022] - 116.48) < 0.001);
    assert(std::abs(donc.get_lower_band()[5029] - 105.92) < 0.001);
    assert(std::abs(donc.get_lower_band()[5030] - 105.92) < 0.001);

    assert(donc.get_middle_band().size() == 5031);
    assert(std::isnan(donc.get_middle_band()[0]));
    assert(std::isnan(donc.get_middle_band()[18]));
    assert(std::abs(donc.get_middle_band()[19] - 98.0) < 0.001);
    assert(std::abs(donc.get_middle_band()[30] - 97.7188) < 0.0001);
    assert(std::abs(donc.get_middle_band()[40] - 92.4062) < 0.0001);
    assert(std::abs(donc.get_middle_band()[51] - 89.9062) < 0.0001);
    assert(std::abs(donc.get_middle_band()[101] - 98.025) < 0.001);
    assert(std::abs(donc.get_middle_band()[5022] - 125.99) < 0.01);
    assert(std::abs(donc.get_middle_band()[5029] - 120.71) < 0.001);
    assert(std::abs(donc.get_middle_band()[5030] - 120.71) < 0.001);
}

// -----------------------------------------------------------------------------

static void test_SupertrendVisitor()  {

    std::cout << "\nTesting SupertrendVisitor{ } ..." << std::endl;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    supertrend_v<double, std::string>   st;

    df.single_act_visit<double, double, double>
        ("IBM_Low", "IBM_High", "IBM_Close", st);

    // Same as calling get_supertrend()
    //
    assert(st.get_result().size() == 5031);
    assert(std::isnan(st.get_result()[0]));
    assert(std::isnan(st.get_result()[8]));
    assert(std::abs(st.get_result()[9] - 86.7938) < 0.0001);
    assert(std::abs(st.get_result()[10] - 86.9581) < 0.0001);
    assert(std::abs(st.get_result()[25] - 91.1886) < 0.0001);
    assert(std::abs(st.get_result()[51] - 98.5394) < 0.0001);
    assert(std::abs(st.get_result()[52] - 90.8008) < 0.0001);
    assert(std::abs(st.get_result()[77] - 118.575) < 0.001);
    assert(std::abs(st.get_result()[101] - 102.913) < 0.001);
    assert(std::abs(st.get_result()[5022] - 128.97) < 0.001);
    assert(std::abs(st.get_result()[5029] - 117.745) < 0.001);
    assert(std::abs(st.get_result()[5030] - 117.745) < 0.001);

    assert(st.get_trend().size() == 5031);
    assert(std::isnan(st.get_trend()[8]));
    assert(st.get_trend()[9] == 1.0);
    assert(st.get_trend()[25] == 1.0);
    assert(st.get_trend()[51] == -1.0);
    assert(st.get_trend()[52] == 1.0);
    assert(st.get_trend()[77] == -1.0);
    assert(st.get_trend()[101] == -1.0);
    assert(st.get_trend()[5030] == -1.0);

    assert(st.get_upper_band().size() == 5031);
    assert(std::isnan(st.get_upper_band()[8]));
    assert(std::abs(st.get_upper_band()[9] - 111.581) < 0.001);
    assert(std::abs(st.get_upper_band()[25] - 107.091) < 0.001);
    assert(std::abs(st.get_upper_band()[51] - 98.5394) < 0.0001);
    assert(std::abs(st.get_upper_band()[101] - 102.913) < 0.001);
    assert(std::abs(st.get_upper_band()[5030] - 117.745) < 0.001);

    assert(st.get_lower_band().size() == 5031);
    assert(std::isnan(st.get_lower_band()[8]));
    assert(std::abs(st.get_lower_band()[9] - 86.7938) < 0.0001);
    assert(std::abs(st.get_lower_band()[25] - 91.1886) < 0.0001);
    assert(std::abs(st.get_lower_band()[51] - 82.7474) < 0.0001);
    assert(std::abs(st.get_lower_band()[101] - 83.2584) < 0.0001);
    assert(std::abs(st.get_lower_band()[5030] - 106.575) < 0.001);
}

// -----------------------------------------------------------------------------

static void test_IchimokuVisitor()  {

    std::cout << "\nTesting IchimokuVisitor{ } ..." << std::endl;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    ichimoku_v<double, std::string> ich;

    df.single_act_visit<double, double, double>
        ("IBM_Low", "IBM_High", "IBM_Close", ich);

    // Same as calling get_tenkan_sen()
    //
    assert(ich.get_result().size() == 5031);
    assert(std::isnan(ich.get_result()[0]));
    assert(std::isnan(ich.get_result()[7]));
    assert(std::abs(ich.get_result()[8] - 97.6875) < 0.0001);
    assert(std::abs(ich.get_result()[25] - 98.5) < 0.001);
    assert(std::abs(ich.get_result()[51] - 95.375) < 0.001);
    assert(std::abs(ich.get_result()[52] - 100.5) < 0.001);
    assert(std::abs(ich.get_result()[101] - 93.825) < 0.001);
    assert(std::abs(ich.get_result()[5022] - 126.17) < 0.001);
    assert(std::abs(ich.get_result()[5030] - 113.035) < 0.001);

    assert(ich.get_kijun_sen().size() == 5031);
    assert(std::isnan(ich.get_kijun_sen()[0]));
    assert(std::isnan(ich.get_kijun_sen()[24]));
    assert(std::abs(ich.get_kijun_sen()[25] - 98.1875) < 0.0001);
    assert(std::abs(ich.get_kijun_sen()[51] - 89.9062) < 0.0001);
    assert(std::abs(ich.get_kijun_sen()[52] - 95.0312) < 0.0001);
    assert(std::abs(ich.get_kijun_sen()[101] - 99.275) < 0.001);
    assert(std::abs(ich.get_kijun_sen()[5022] - 125.99) < 0.01);
    assert(std::abs(ich.get_kijun_sen()[5030] - 120.71) < 0.001);

    assert(ich.get_senkou_span_a().size() == 5031);
    assert(std::isnan(ich.get_senkou_span_a()[0]));
    assert(std::isnan(ich.get_senkou_span_a()[50]));
    assert(std::abs(ich.get_senkou_span_a()[51] - 98.3438) < 0.0001);
    assert(std::abs(ich.get_senkou_span_a()[52] - 98.3438) < 0.0001);
    assert(std::abs(ich.get_senkou_span_a()[77] - 92.6406) < 0.0001);
    assert(std::abs(ich.get_senkou_span_a()[101] - 109.096) < 0.001);
    assert(std::abs(ich.get_senkou_span_a()[5022] - 125.225) < 0.001);
    assert(std::abs(ich.get_senkou_span_a()[5030] - 122.183) < 0.001);

    assert(ich.get_senkou_span_b().size() == 5031);
    assert(std::isnan(ich.get_senkou_span_b()[0]));
    assert(std::isnan(ich.get_senkou_span_b()[76]));
    assert(std::abs(ich.get_senkou_span_b()[77] - 92.4062) < 0.0001);
    assert(std::abs(ich.get_senkou_span_b()[101] - 99.3512) < 0.0001);
    assert(std::abs(ich.get_senkou_span_b()[5022] - 123.685) < 0.001);
    assert(std::abs(ich.get_senkou_span_b()[5030] - 124.325) < 0.001);

    assert(ich.get_chikou_span().size() == 5031);
    assert(std::abs(ich.get_chikou_span()[0] - 97.0) < 0.001);
    assert(std::abs(ich.get_chikou_span()[9] - 81.5625) < 0.0001);
    assert(std::abs(ich.get_chikou_span()[25] - 96.6875) < 0.0001);
    assert(std::abs(ich.get_chikou_span()[101] - 115.9) < 0.001);
    assert(! std::isnan(ich.get_chikou_span()[5004]));
    assert(std::isnan(ich.get_chikou_span()[5005]));
    assert(std::isnan(ich.get_chikou_span()[5030]));
}

// -----------------------------------------------------------------------------

static void test_ValueAtRiskVisitor()  {

    std::cout << "\nTesting ValueAtRiskVisitor{ } ..." << std::endl;

    constexpr double            nval = std::numeric_limits<double>::quiet_NaN();
    ULDataFrame                 df;
    StlVecType<unsigned long>   idxvec =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473 };
    StlVecType<double>          d1 =
        { 2.5, 2.45, -0.65, -0.1, -1.1, 1.87, 0.98, 0.34, 1.56, -0.34, 2.3,
          -0.34, -1.9, 0.387, 0.123, 1.06, -0.65, 2.03, 0.4, -1.0, 0.59 };
    StlVecType<double>          with_nan =
        { nval, 0.01, -0.02, 0.005, nval, 0.03, -0.015, 0.007, -0.04, 0.02,
          0.011, -0.003, 0.0, 0.025, -0.01, nval, nval, nval, nval, nval,
          nval };

    df.load_data(std::move(idxvec),
                 std::make_pair("d1", d1),
                 std::make_pair("with_nan", with_nan));

    // Historical
    {
        varisk_v<double>    v90 { 0.90 };
        varisk_v<double>    v95;  // Default confidence is 95%
        varisk_v<double>    v99 { 0.99 };

        df.single_act_visit<double>("d1", v90);
        df.single_act_visit<double>("d1", v95);
        df.single_act_visit<double>("d1", v99);

        assert(std::abs(v90.get_var() - 1.0) < 0.000001);
        assert(std::abs(v90.get_cvar() - 1.333333) < 0.000001);
        assert(std::abs(v95.get_var() - 1.1) < 0.000001);
        assert(std::abs(v95.get_cvar() - 1.5) < 0.000001);
        assert(v95.get_result() == v95.get_var());
        assert(std::abs(v99.get_var() - 1.74) < 0.000001);
        assert(std::abs(v99.get_cvar() - 1.9) < 0.000001);
        assert(v90.get_cvar() >= v90.get_var());
        assert(v95.get_cvar() >= v95.get_var());
        assert(v99.get_cvar() >= v99.get_var());
    }

    // Gaussian
    {
        varisk_v<double>    g90 { 0.90, var_policy::gaussian };
        varisk_v<double>    g95 { 0.95, var_policy::gaussian };
        varisk_v<double>    g95b { 0.95, var_policy::gaussian, true };
        varisk_v<double>    g99 { 0.99, var_policy::gaussian };

        df.single_act_visit<double>("d1", g90);
        df.single_act_visit<double>("d1", g95);
        df.single_act_visit<double>("d1", g95b);
        df.single_act_visit<double>("d1", g99);

        assert(std::abs(g90.get_var() - 1.123424) < 0.000001);
        assert(std::abs(g90.get_cvar() - 1.723327) < 0.000001);
        assert(std::abs(g95.get_var() - 1.583778) < 0.000001);
        assert(std::abs(g95.get_cvar() - 2.113262) < 0.000001);
        assert(std::abs(g95b.get_var() - 1.533547) < 0.000001);
        assert(std::abs(g95b.get_cvar() - 2.050271) < 0.000001);
        assert(std::abs(g99.get_var() - 2.447324) < 0.000001);
        assert(std::abs(g99.get_cvar() - 2.876714) < 0.000001);
    }

    // NaN values are skipped
    {
        varisk_v<double>    hist { 0.90 };
        varisk_v<double>    gaus { 0.90, var_policy::gaussian };

        df.single_act_visit<double>("with_nan", hist);
        df.single_act_visit<double>("with_nan", gaus);

        assert(std::abs(hist.get_var() - 0.019) < 0.000001);
        assert(std::abs(hist.get_cvar() - 0.03) < 0.000001);
        assert(std::abs(gaus.get_var() - 0.0233427) < 0.0000001);
        assert(std::abs(gaus.get_cvar() - 0.0325343) < 0.0000001);
    }

    // No valid data
    {
        StlVecType<unsigned long>   idx2 = { 1, 2, 3 };
        StlVecType<double>          all_nan = { nval, nval, nval };
        ULDataFrame                 df2;

        df2.load_data(std::move(idx2), std::make_pair("all_nan", all_nan));

        varisk_v<double>    hist;
        varisk_v<double>    gaus { 0.95, var_policy::gaussian };

        df2.single_act_visit<double>("all_nan", hist);
        df2.single_act_visit<double>("all_nan", gaus);
        assert(std::isnan(hist.get_var()) && std::isnan(hist.get_cvar()));
        assert(std::isnan(gaus.get_var()) && std::isnan(gaus.get_cvar()));
    }

#ifdef HMDF_SANITY_EXCEPTIONS
    for (const double c : { 0.0, 1.0, -0.5, 1.5 })  {
        varisk_v<double>    bad_conf { c };
        bool                thrown { false };

        try  {
            df.single_act_visit<double>("d1", bad_conf);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);
    }
#endif // HMDF_SANITY_EXCEPTIONS

    StrDataFrame    ibm_df;  // Real data

    try  {
        ibm_df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    ibm_df.load_result_as_column<double>(
        "IBM_Close",
        ReturnVisitor<double, std::string>(return_policy::percentage),
        "IBM_Return");

    varisk_v<double, std::string>   h90 { 0.90 };
    varisk_v<double, std::string>   h95 { 0.95 };
    varisk_v<double, std::string>   h99 { 0.99 };
    varisk_v<double, std::string>   g90b { 0.90, var_policy::gaussian, true };
    varisk_v<double, std::string>   g95 { 0.95, var_policy::gaussian };
    varisk_v<double, std::string>   g99 { 0.99, var_policy::gaussian };

    ibm_df.single_act_visit<double>("IBM_Return", h90);
    ibm_df.single_act_visit<double>("IBM_Return", h95);
    ibm_df.single_act_visit<double>("IBM_Return", h99);
    ibm_df.single_act_visit<double>("IBM_Return", g90b);
    ibm_df.single_act_visit<double>("IBM_Return", g95);
    ibm_df.single_act_visit<double>("IBM_Return", g99);

    assert(std::abs(h90.get_var() - 0.0155130) < 0.0000001);
    assert(std::abs(h90.get_cvar() - 0.0289660) < 0.0000001);
    assert(std::abs(h95.get_var() - 0.0235495) < 0.0000001);
    assert(std::abs(h95.get_cvar() - 0.0388069) < 0.0000001);
    assert(std::abs(h99.get_var() - 0.0490875) < 0.0000001);
    assert(std::abs(h99.get_cvar() - 0.0623592) < 0.0000001);
    assert(std::abs(g90b.get_var() - 0.0203943) < 0.0000001);
    assert(std::abs(g90b.get_cvar() - 0.0279850) < 0.0000001);
    assert(std::abs(g95.get_var() - 0.0262219) < 0.0000001);
    assert(std::abs(g95.get_cvar() - 0.0329222) < 0.0000001);
    assert(std::abs(g99.get_var() - 0.0371496) < 0.0000001);
    assert(std::abs(g99.get_cvar() - 0.0425833) < 0.0000001);
}

// -----------------------------------------------------------------------------

static void test_CalmarRatioVisitor()  {

    std::cout << "\nTesting CalmarRatioVisitor{ } ..." << std::endl;

    const double                nval = std::numeric_limits<double>::quiet_NaN();
    const double                inf = std::numeric_limits<double>::infinity();
    ULDataFrame                 df;
    StlVecType<unsigned long>   idxvec =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473 };
    StlVecType<double>          rets =
        { 0.025, 0.0245, -0.0065, -0.001, -0.011, 0.0187, 0.0098, 0.0034,
          0.0156, -0.0034, 0.023, -0.0034, -0.019, 0.00387, 0.00123, 0.0106,
          -0.0065, 0.0203, 0.004, -0.01, 0.0059 };
    StlVecType<double>          with_nan =
        { nval, 0.01, -0.02, 0.005, nval, 0.03, -0.015, 0.007, -0.04, 0.02,
          0.011, -0.003, 0.0, 0.025, -0.01, nval, nval, nval, nval, nval,
          nval };
    StlVecType<double>          no_loss =
        { 0.01, 0.02, 0.0, 0.01, 0.005, 0.0, 0.0, 0.01, 0.0, 0.003, 0.0,
          0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0 };
    StlVecType<double>          flat(21, 0.0);
    StlVecType<double>          wipeout =
        { 0.5, -1.5, 0.2, 0.1, 0.1, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
          0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0 };

    df.load_data(std::move(idxvec),
                 std::make_pair("rets", rets),
                 std::make_pair("with_nan", with_nan),
                 std::make_pair("no_loss", no_loss),
                 std::make_pair("flat", flat),
                 std::make_pair("wipeout", wipeout));

    calmarr_v<double>   calmar;

    df.single_act_visit<double>("rets", calmar);
    assert(std::abs(calmar.get_result() - 109.786065) < 0.000001);
    assert(std::abs(calmar.get_annualized_return() - 2.452116) < 0.000001);
    assert(std::abs(calmar.get_max_drawdown() - 0.0223354) < 0.0000001);

    // Same numbers, but interpreted as log returns. Compounding is different,
    // so the results are different.
    //
    {
        calmarr_v<double>   calmar_log { 252, true };

        df.single_act_visit<double>("rets", calmar_log);
        assert(std::abs(calmar_log.get_result() - 114.200555) < 0.000001);
        assert(std::abs(calmar_log.get_annualized_return() - 2.529655) <
               0.000001);
        assert(std::abs(calmar_log.get_max_drawdown() - 0.0221510) <
               0.0000001);
    }

    // NaNs are skipped
    //
    {
        calmarr_v<double>   calmar_nan;

        df.single_act_visit<double>("with_nan", calmar_nan);
        assert(std::abs(calmar_nan.get_result() - 8.574800) < 0.000001);
        assert(std::abs(calmar_nan.get_annualized_return() - 0.409711) <
               0.000001);
        assert(std::abs(calmar_nan.get_max_drawdown() - 0.0477808) <
               0.0000001);
    }

    // No drawdown: +infinity, if there is a gain. NaN, if there is none.
    //
    {
        calmarr_v<double>   calmar_nl;
        calmarr_v<double>   calmar_flat;

        df.single_act_visit<double>("no_loss", calmar_nl);
        df.single_act_visit<double>("flat", calmar_flat);
        assert(calmar_nl.get_max_drawdown() == 0.0);
        assert(calmar_nl.get_annualized_return() > 0.0);
        assert(calmar_nl.get_result() == inf);
        assert(calmar_flat.get_max_drawdown() == 0.0);
        assert(calmar_flat.get_annualized_return() == 0.0);
        assert(std::isnan(calmar_flat.get_result()));
    }

    // A return of -150% wipes out the equity curve
    //
    {
        calmarr_v<double>   calmar_wo;

        df.single_act_visit<double>("wipeout", calmar_wo);
        assert(calmar_wo.get_max_drawdown() == 1.0);
        assert(calmar_wo.get_annualized_return() == -1.0);
        assert(calmar_wo.get_result() == -1.0);
    }

#ifdef HMDF_SANITY_EXCEPTIONS
    {
        calmarr_v<double>   bad { 0 };
        bool                thrown { false };

        try  {
            df.single_act_visit<double>("rets", bad);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);
    }
#endif // HMDF_SANITY_EXCEPTIONS

    // Real data
    //
    StrDataFrame    ibm_df;

    try  {
        ibm_df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    ibm_df.load_result_as_column<double>(
        "IBM_Close",
        ReturnVisitor<double, std::string>(return_policy::percentage),
        "IBM_Return");
    ibm_df.load_result_as_column<double>(
        "IBM_Close",
        ReturnVisitor<double, std::string>(return_policy::log),
        "IBM_Log_Return");

    calmarr_v<double, std::string>  ibm_calmar;
    calmarr_v<double, std::string>  ibm_calmar_log { 252, true };
    calmarr_v<double, std::string>  ibm_calmar_monthly { 12 };

    ibm_df.single_act_visit<double>("IBM_Return", ibm_calmar);
    ibm_df.single_act_visit<double>("IBM_Log_Return", ibm_calmar_log);
    ibm_df.single_act_visit<double>("IBM_Return", ibm_calmar_monthly);

    assert(std::abs(ibm_calmar.get_result() - 0.0111663) < 0.0000001);
    assert(std::abs(ibm_calmar.get_annualized_return() - 0.00627036) <
           0.00000001);
    assert(std::abs(ibm_calmar.get_max_drawdown() - 0.561545) < 0.000001);

    // Percentage and log returns of the same prices describe the same equity
    // curve
    //
    assert(std::abs(ibm_calmar_log.get_result() -
                    ibm_calmar.get_result()) < 0.000001);
    assert(std::abs(ibm_calmar_log.get_max_drawdown() -
                    ibm_calmar.get_max_drawdown()) < 0.000001);

    assert(std::abs(ibm_calmar_monthly.get_result() - 0.000530146) <
           0.000000001);
    assert(std::abs(ibm_calmar_monthly.get_annualized_return() -
                    0.000297701) < 0.000000001);
}

// -----------------------------------------------------------------------------

static void test_InformationRatioVisitor()  {

    std::cout << "\nTesting InformationRatioVisitor{ } ..." << std::endl;

    const double                nval = std::numeric_limits<double>::quiet_NaN();
    ULDataFrame                 df;
    StlVecType<unsigned long>   idxvec =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473 };
    StlVecType<double>          asset =
        { 2.5, 2.45, -0.65, -0.1, -1.1, 1.87, 0.98, 0.34, 1.56, -0.34, 2.3,
          -0.34, -1.9, 0.387, 0.123, 1.06, -0.65, 2.03, 0.4, -1.0, 0.59 };
    StlVecType<double>          benchmark =
        { 0.2, 0.58, -0.60, -0.08, 0.05, 0.87, 0.2, 0.4, 0.5, 0.06, 0.3,
          -0.34, -0.9, 0.8, -0.4, 0.86, 0.01, 1.02, -0.02, -1.5, 0.2 };
    StlVecType<double>          asset_nan =
        { nval, 0.01, -0.02, 0.005, nval, 0.03, -0.015, 0.007, -0.04, 0.02,
          0.011, -0.003, 0.0, 0.025, -0.01, nval, nval, nval, nval, nval,
          nval };
    StlVecType<double>          bench_nan =
        { nval, 0.005, -0.01, 0.002, 0.01, nval, -0.01, 0.003, -0.02, 0.01,
          0.004, -0.001, 0.001, 0.02, -0.02, nval, nval, nval, nval, nval,
          nval };

    df.load_data(std::move(idxvec),
                 std::make_pair("asset", asset),
                 std::make_pair("benchmark", benchmark),
                 std::make_pair("asset_nan", asset_nan),
                 std::make_pair("bench_nan", bench_nan));

    infor_v<double> ir;
    infor_v<double> ir_biased { true };
    infor_v<double> ir_ann { false, 252 };
    infor_v<double> ir_biased_ann { true, 252 };

    df.single_act_visit<double, double>("asset", "benchmark", ir);
    df.single_act_visit<double, double>("asset", "benchmark", ir_biased);
    df.single_act_visit<double, double>("asset", "benchmark", ir_ann);
    df.single_act_visit<double, double>("asset", "benchmark", ir_biased_ann);

    assert(std::abs(ir.get_result() - 0.425631) < 0.000001);
    assert(std::abs(ir.get_active_return() - 0.395238) < 0.000001);
    assert(std::abs(ir.get_tracking_error() - 0.928594) < 0.000001);
    assert(std::abs(ir_biased.get_result() - 0.436142) < 0.000001);
    assert(std::abs(ir_biased.get_tracking_error() - 0.906215) < 0.000001);
    assert(std::abs(ir_ann.get_result() - 6.756680) < 0.000001);
    assert(std::abs(ir_ann.get_active_return() - 99.6) < 0.000001);
    assert(std::abs(ir_ann.get_tracking_error() - 14.740967) < 0.000001);
    assert(std::abs(ir_biased_ann.get_result() - 6.923537) < 0.000001);

    // Annualizing multiplies IR by sqrt(periods per year)
    //
    assert(std::abs(ir_ann.get_result() - ir.get_result() * std::sqrt(252.0))
           < 0.000001);

    // Same as SharpeRatioVisitor, when the benchmark is a risk-free rate
    //
    {
        sharper_v<double>   sharpe;

        df.single_act_visit<double, double>("asset", "benchmark", sharpe);
        assert(std::abs(ir.get_result() - sharpe.get_result()) < 0.000001);
    }

    // Pairs with a NaN in either column are skipped
    //
    {
        infor_v<double> ir_nan { false, 12 };

        df.single_act_visit<double, double>("asset_nan", "bench_nan", ir_nan);
        assert(std::abs(ir_nan.get_result() - 0.196921) < 0.000001);
        assert(std::abs(ir_nan.get_active_return() - 0.006) < 0.000001);
        assert(std::abs(ir_nan.get_tracking_error() - 0.0304691) < 0.0000001);
    }

    // Identical series: no active return and no tracking error
    //
    {
        infor_v<double> ir_same;

        df.single_act_visit<double, double>("asset", "asset", ir_same);
        assert(std::isnan(ir_same.get_result()));
    }

#ifdef HMDF_SANITY_EXCEPTIONS
    {
        infor_v<double> bad { false, 0 };
        bool            thrown { false };

        try  {
            df.single_act_visit<double, double>("asset", "benchmark", bad);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);
    }
#endif // HMDF_SANITY_EXCEPTIONS

    // Real data: percentage return of close vs. percentage return of
    // dividend-adjusted close
    //
    StrDataFrame    ibm_df;

    try  {
        ibm_df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    ibm_df.load_result_as_column<double>(
        "IBM_Close",
        ReturnVisitor<double, std::string>(return_policy::percentage),
        "IBM_Return");
    ibm_df.load_result_as_column<double>(
        "IBM_Adj_Close",
        ReturnVisitor<double, std::string>(return_policy::percentage),
        "IBM_Adj_Return");

    infor_v<double, std::string>    ibm_ir;
    infor_v<double, std::string>    ibm_ir_biased { true };
    infor_v<double, std::string>    ibm_ir_ann { false, 252 };

    ibm_df.single_act_visit<double, double>
        ("IBM_Return", "IBM_Adj_Return", ibm_ir);
    ibm_df.single_act_visit<double, double>
        ("IBM_Return", "IBM_Adj_Return", ibm_ir_biased);
    ibm_df.single_act_visit<double, double>
        ("IBM_Return", "IBM_Adj_Return", ibm_ir_ann);

    assert(std::abs(ibm_ir.get_result() - -0.109152) < 0.000001);
    assert(std::abs(ibm_ir.get_active_return() - -0.0000892633) < 0.0000000001);
    assert(std::abs(ibm_ir.get_tracking_error() - 0.000817790) < 0.000000001);
    assert(std::abs(ibm_ir_biased.get_result() - -0.109163) < 0.000001);
    assert(std::abs(ibm_ir_ann.get_result() - -1.732730) < 0.000001);
    assert(std::abs(ibm_ir_ann.get_active_return() - -0.0224943) < 0.0000001);
    assert(std::abs(ibm_ir_ann.get_tracking_error() - 0.0129820) < 0.0000001);
}

// -----------------------------------------------------------------------------

static void test_EWMAVolVisitor()  {

    std::cout << "\nTesting EWMAVolVisitor{ } ..." << std::endl;

    const double                nval = std::numeric_limits<double>::quiet_NaN();
    ULDataFrame                 df;
    StlVecType<unsigned long>   idxvec =
        { 123450, 123451, 123452, 123453, 123454, 123455,
          123456, 123457, 123458, 123459, 123460, 123461 };
    StlVecType<double>          ret =
        { 0.01, -0.02, 0.015, nval, 0.005, -0.03,
          0.02, 0.0, -0.01, 0.025, nval, -0.015 };
    StlVecType<double>          lead_nan = { nval, nval, 0.01, -0.02, 0.03 };

    df.load_data(std::move(idxvec), std::make_pair("ret", ret));

    ewma_vol_v<double>  ewma_94;
    ewma_vol_v<double>  ewma_8 { 0.8, 1 };

    df.single_act_visit<double>("ret", ewma_94);
    df.single_act_visit<double>("ret", ewma_8);

    const auto  &r94 = ewma_94.get_result();
    const auto  &r8 = ewma_8.get_result();

    assert(r94.size() == 12);
    assert(r8.size() == 12);

    // The first valid observation seeds the variance
    //
    assert(std::abs(r8[0] - 0.01) < 0.000001);
    assert(std::abs(r94[0] - 0.01 * std::sqrt(252.0)) < 0.000001);

    assert(std::abs(r94[1] - 0.17244129) < 0.00000001);
    assert(std::abs(r94[2] - 0.17707016) < 0.00000001);
    assert(std::abs(r94[4] - 0.17277329) < 0.00000001);
    assert(std::abs(r94[5] - 0.20412637) < 0.00000001);
    assert(std::abs(r94[9] - 0.22006037) < 0.00000001);
    assert(std::abs(r94[11] - 0.22118538) < 0.00000001);
    assert(std::abs(r8[1] - 0.01264911) < 0.00000001);
    assert(std::abs(r8[11] - 0.01694526) < 0.00000001);

    // NaN observations give NaN results and are skipped by the recursion
    //
    assert(std::isnan(r94[3]) && std::isnan(r94[10]));
    assert(std::isnan(r8[3]) && std::isnan(r8[10]));

    // Annualizing multiplies the per period volatility by sqrt(252)
    //
    {
        ewma_vol_v<double>  ewma_94_pp { 0.94, 1 };

        df.single_act_visit<double>("ret", ewma_94_pp);
        for (size_t i = 0; i < 12; ++i)
            if (! std::isnan(r94[i]))
                assert(std::abs(r94[i] -
                                ewma_94_pp.get_result()[i] * std::sqrt(252.0))
                       < 0.000001);
    }

    // Leading NaNs, as from ReturnVisitor
    //
    {
        ULDataFrame df2;

        df2.load_data(StlVecType<unsigned long> { 1, 2, 3, 4, 5 },
                      std::make_pair("ret", lead_nan));

        ewma_vol_v<double>  ewma_lead { 0.94, 1 };

        df2.single_act_visit<double>("ret", ewma_lead);
        assert(std::isnan(ewma_lead.get_result()[0]));
        assert(std::isnan(ewma_lead.get_result()[1]));
        assert(std::abs(ewma_lead.get_result()[2] - 0.01) < 0.00000001);
        assert(std::abs(ewma_lead.get_result()[3] - 0.01086278) < 0.00000001);
        assert(std::abs(ewma_lead.get_result()[4] - 0.01284212) < 0.00000001);
    }

#ifdef HMDF_SANITY_EXCEPTIONS
    {
        ewma_vol_v<double>  bad_lambda { 1.0 };
        ewma_vol_v<double>  bad_periods { 0.94, 0 };
        bool                thrown { false };

        try  {
            df.single_act_visit<double>("ret", bad_lambda);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);

        thrown = false;
        try  {
            df.single_act_visit<double>("ret", bad_periods);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);
    }
#endif // HMDF_SANITY_EXCEPTIONS

    // Real data: percentage returns of IBM close
    //
    StrDataFrame    ibm_df;

    try  {
        ibm_df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    ibm_df.load_result_as_column<double>(
        "IBM_Close",
        ReturnVisitor<double, std::string>(return_policy::percentage),
        "IBM_Return");

    ewma_vol_v<double, std::string> ibm_94;
    ewma_vol_v<double, std::string> ibm_97 { 0.97, 1 };

    ibm_df.single_act_visit<double>("IBM_Return", ibm_94);
    ibm_df.single_act_visit<double>("IBM_Return", ibm_97);

    const auto  &i94 = ibm_94.get_result();
    const auto  &i97 = ibm_97.get_result();

    assert(i94.size() == 5031);
    assert(std::isnan(i94[0]));
    assert(std::abs(i94[1] - 0.54357858) < 0.00000001);
    assert(std::abs(i94[2] - 0.53153471) < 0.00000001);
    assert(std::abs(i94[100] - 0.56048032) < 0.00000001);
    assert(std::abs(i94[2500] - 0.14034458) < 0.00000001);
    assert(std::abs(i94[5030] - 0.36545901) < 0.00000001);
    assert(std::isnan(i97[0]));
    assert(std::abs(i97[1] - 0.03424223) < 0.00000001);
    assert(std::abs(i97[100] - 0.03473627) < 0.00000001);
    assert(std::abs(i97[2500] - 0.01018846) < 0.00000001);
    assert(std::abs(i97[5030] - 0.02107590) < 0.00000001);
}

// -----------------------------------------------------------------------------

static void test_RogersSatchellVolVisitor()  {

    std::cout << "\nTesting RogersSatchellVolVisitor{ } ..." << std::endl;

    ULDataFrame                 df;
    StlVecType<unsigned long>   idxvec =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456, 123457,
          123458, 123459, 123460, 123461, 123462, 123463, 123464 };
    StlVecType<double>          open =
        { 100.0, 101.2, 100.5, 102.3, 103.1, 102.0, 101.4, 103.8,
          104.5, 103.2, 105.0, 106.1, 105.3, 104.2, 105.9 };
    StlVecType<double>          high =
        { 101.8, 101.9, 102.6, 103.5, 103.4, 102.4, 104.0, 105.0,
          104.9, 105.3, 106.5, 106.3, 105.6, 106.0, 107.0 };
    StlVecType<double>          low =
        { 99.5, 100.1, 100.2, 101.9, 101.8, 100.9, 101.0, 103.2,
          102.8, 102.9, 104.6, 104.8, 103.9, 103.8, 105.5 };
    StlVecType<double>          close =
        { 101.0, 100.6, 102.0, 103.0, 102.2, 101.5, 103.5, 104.4,
          103.0, 104.8, 105.9, 105.0, 104.5, 105.6, 106.4 };

    df.load_data(std::move(idxvec),
                 std::make_pair("open", open),
                 std::make_pair("high", high),
                 std::make_pair("low", low),
                 std::make_pair("close", close));

    rs_vol_v<double>    rs_5 { 5, 252 };
    rs_vol_v<double>    rs_3 { 3, 1 };
    rs_vol_v<double>    rs_all { 15, 252 };

    df.single_act_visit<double, double, double, double>
        ("low", "high", "open", "close", rs_5);
    df.single_act_visit<double, double, double, double>
        ("low", "high", "open", "close", rs_3);
    df.single_act_visit<double, double, double, double>
        ("low", "high", "open", "close", rs_all);

    const auto  &r5 = rs_5.get_result();
    const auto  &r3 = rs_3.get_result();

    assert(r5.size() == 15);
    assert(r3.size() == 15);

    // The first roll count - 1 results are NaN
    //
    for (size_t i = 0; i < 4; ++i)  assert(std::isnan(r5[i]));
    for (size_t i = 0; i < 2; ++i)  assert(std::isnan(r3[i]));

    assert(std::abs(r5[4] - 0.18989137) < 0.00000001);
    assert(std::abs(r5[5] - 0.17368440) < 0.00000001);
    assert(std::abs(r5[6] - 0.18434049) < 0.00000001);
    assert(std::abs(r5[9] - 0.18799629) < 0.00000001);
    assert(std::abs(r5[14] - 0.15905491) < 0.00000001);
    assert(std::abs(r3[2] - 0.01333207) < 0.00000001);
    assert(std::abs(r3[3] - 0.01177596) < 0.00000001);
    assert(std::abs(r3[14] - 0.01045614) < 0.00000001);

    // One window covering all of the data
    //
    assert(std::abs(rs_all.get_result()[14] - 0.17953626) < 0.00000001);
    for (size_t i = 0; i < 14; ++i)  assert(std::isnan(rs_all.get_result()[i]));

    // Annualizing multiplies the per period volatility by sqrt(252)
    //
    {
        rs_vol_v<double>    rs_5_pp { 5, 1 };

        df.single_act_visit<double, double, double, double>
            ("low", "high", "open", "close", rs_5_pp);
        for (size_t i = 4; i < 15; ++i)
            assert(std::abs(r5[i] -
                            rs_5_pp.get_result()[i] * std::sqrt(252.0))
                   < 0.000001);
    }

    // A flat bar (O = H = L = C) has no volatility
    //
    {
        ULDataFrame df2;

        df2.load_data(StlVecType<unsigned long> { 1, 2, 3 },
                      std::make_pair("open", StlVecType<double> { 5, 5, 5 }),
                      std::make_pair("high", StlVecType<double> { 5, 5, 5 }),
                      std::make_pair("low", StlVecType<double> { 5, 5, 5 }),
                      std::make_pair("close", StlVecType<double> { 5, 5, 5 }));

        rs_vol_v<double>    rs_flat { 2, 252 };

        df2.single_act_visit<double, double, double, double>
            ("low", "high", "open", "close", rs_flat);
        assert(std::isnan(rs_flat.get_result()[0]));
        assert(rs_flat.get_result()[1] == 0.0);
        assert(rs_flat.get_result()[2] == 0.0);
    }

#ifdef HMDF_SANITY_EXCEPTIONS
    {
        rs_vol_v<double>    bad_roll { 16, 252 };
        rs_vol_v<double>    zero_roll { 0, 252 };
        bool                thrown { false };

        try  {
            df.single_act_visit<double, double, double, double>
                ("low", "high", "open", "close", bad_roll);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);

        thrown = false;
        try  {
            df.single_act_visit<double, double, double, double>
                ("low", "high", "open", "close", zero_roll);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);
    }
#endif // HMDF_SANITY_EXCEPTIONS

    // Real data: IBM OHLC
    //
    StrDataFrame    ibm_df;

    try  {
        ibm_df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    rs_vol_v<double, std::string>   ibm_30 { 30, 252 };
    rs_vol_v<double, std::string>   ibm_20 { 20, 1 };

    ibm_df.single_act_visit<double, double, double, double>
        ("IBM_Low", "IBM_High", "IBM_Open", "IBM_Close", ibm_30);
    ibm_df.single_act_visit<double, double, double, double>
        ("IBM_Low", "IBM_High", "IBM_Open", "IBM_Close", ibm_20);

    const auto  &i30 = ibm_30.get_result();
    const auto  &i20 = ibm_20.get_result();

    assert(i30.size() == 5031);
    assert(std::isnan(i30[28]));
    assert(std::abs(i30[29] - 0.38856109) < 0.00000001);
    assert(std::abs(i30[30] - 0.38751657) < 0.00000001);
    assert(std::abs(i30[100] - 0.46112102) < 0.00000001);
    assert(std::abs(i30[2500] - 0.11169911) < 0.00000001);
    assert(std::abs(i30[5030] - 0.23118449) < 0.00000001);
    assert(std::isnan(i20[18]));
    assert(std::abs(i20[19] - 0.02103504) < 0.00000001);
    assert(std::abs(i20[100] - 0.02815175) < 0.00000001);
    assert(std::abs(i20[2500] - 0.00672148) < 0.00000001);
    assert(std::abs(i20[5030] - 0.01490774) < 0.00000001);
}

// -----------------------------------------------------------------------------

static void test_AmihudIlliquidityVisitor()  {

    std::cout << "\nTesting AmihudIlliquidityVisitor{ } ..." << std::endl;

    auto    near = [](double a, double b) -> bool  {
        return (std::abs(a - b) <= 1e-9 * std::abs(b) + 1e-18);
    };

    ULDataFrame                 df;
    StlVecType<unsigned long>   idxvec =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456, 123457,
          123458, 123459, 123460, 123461, 123462, 123463, 123464 };
    StlVecType<double>          close =
        { 101.0, 100.6, 102.0, 103.0, 102.2, 101.5, 103.5, 104.4,
          103.0, 104.8, 105.9, 105.0, 104.5, 105.6, 106.4 };
    StlVecType<long>            volume =
        { 1200000, 950000, 1100000, 1500000, 800000, 700000, 1300000,
          1600000, 900000, 1000000, 1700000, 1250000, 600000, 1400000,
          1800000 };

    df.load_data(std::move(idxvec),
                 std::make_pair("close", close),
                 std::make_pair("volume", volume));

    amihud_v<double>    am_5 { 5, 1e6 };
    amihud_v<double>    am_3 { 3, 1 };

    df.single_act_visit<double, long>("close", "volume", am_5);
    df.single_act_visit<double, long>("close", "volume", am_3);

    const auto  &r5 = am_5.get_result();
    const auto  &d5 = am_5.get_daily_illiq();
    const auto  &r3 = am_3.get_result();

    assert(r5.size() == 15);
    assert(d5.size() == 15);
    assert(r3.size() == 15);

    // Index 0 has no return. The first roll count results are NaN.
    //
    assert(std::isnan(d5[0]));
    for (size_t i = 0; i < 5; ++i)  assert(std::isnan(r5[i]));
    for (size_t i = 0; i < 3; ++i)  assert(std::isnan(r3[i]));

    assert(near(d5[1], 4.1439740918739814e-05));
    assert(near(d5[2], 0.00012403298568659405));
    assert(near(d5[3], 6.345580303318716e-05));
    assert(near(d5[14], 3.955596060859331e-05));
    assert(near(r5[5], 8.406546055166938e-05));
    assert(near(r5[6], 0.00010506689697964483));
    assert(near(r5[7], 9.067176077852451e-05));
    assert(near(r5[14], 6.195153176729681e-05));
    assert(near(r3[3], 7.630950987950701e-11));
    assert(near(r3[14], 6.223471135751873e-11));

    // Scaling is linear
    //
    {
        amihud_v<double>    am_5_unit { 5, 1 };

        df.single_act_visit<double, long>("close", "volume", am_5_unit);
        for (size_t i = 5; i < 15; ++i)
            assert(near(r5[i], am_5_unit.get_result()[i] * 1e6));
    }

    // A zero volume bar and a NaN close give NaN bars that the rolling mean
    // skips. The bar after a NaN close has no valid previous close.
    //
    {
        ULDataFrame df2;
        auto        volume2 = volume;
        auto        close2 = close;

        volume2[7] = 0;
        close2[9] = std::numeric_limits<double>::quiet_NaN();
        df2.load_data(StlVecType<unsigned long> {
                          1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15 },
                      std::make_pair("close", close2),
                      std::make_pair("volume", volume2));

        amihud_v<double>    am_skip { 3, 1e6 };

        df2.single_act_visit<double, long>("close", "volume", am_skip);

        const auto  &rs = am_skip.get_result();
        const auto  &ds = am_skip.get_daily_illiq();

        for (size_t i : { 0, 7, 9, 10 })  assert(std::isnan(ds[i]));
        for (size_t i : { 1, 2, 3, 4, 5, 6, 8, 11, 12, 13, 14 })
            assert(! std::isnan(ds[i]));

        assert(std::isnan(rs[2]));
        assert(near(rs[3], 7.6309509879507e-05));
        assert(near(rs[4], 9.416207459634486e-05));
        assert(near(rs[6], 0.00011261523205948096));
        assert(near(rs[7], 0.00012142413055459477));
        assert(near(rs[8], 0.00014555335195985734));
        assert(near(rs[9], 0.0001446597808610977));
        assert(near(rs[10], 0.0001446597808610977));  // only bar 8 is valid
        assert(near(rs[11], 6.475111290975344e-05));
        assert(near(rs[14], 6.223471135751874e-05));

        // A window with no valid bar is NaN
        //
        amihud_v<double>    am_one { 1, 1e6 };

        df2.single_act_visit<double, long>("close", "volume", am_one);
        assert(std::isnan(am_one.get_result()[7]));
        assert(std::isnan(am_one.get_result()[9]));
        assert(std::isnan(am_one.get_result()[10]));
        assert(near(am_one.get_result()[8], ds[8]));
    }

#ifdef HMDF_SANITY_EXCEPTIONS
    {
        amihud_v<double>    bad_roll { 15, 1 };
        amihud_v<double>    zero_roll { 0, 1 };
        bool                thrown { false };

        try  {
            df.single_act_visit<double, long>("close", "volume", bad_roll);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);

        thrown = false;
        try  {
            df.single_act_visit<double, long>("close", "volume", zero_roll);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);
    }
#endif // HMDF_SANITY_EXCEPTIONS

    // Large data, which takes the multithreaded path. The reference is a
    // plain scalar loop.
    //
    {
        constexpr size_t    N { 300000 };
        ULDataFrame         df_big;
        StlVecType<double>  big_close(N);
        StlVecType<long>    big_volume(N);

        for (size_t i = 0; i < N; ++i)  {
            big_close[i] = 50.0 + 10.0 * std::sin(double(i) * 0.001) +
                           0.5 * std::cos(double(i) * 0.37);
            big_volume[i] = long(1000 + (i * 7919) % 5000);
        }
        big_volume[1000] = 0;

        StlVecType<unsigned long>   big_idx(N);

        std::iota(big_idx.begin(), big_idx.end(), 0UL);
        df_big.load_data(std::move(big_idx),
                         std::make_pair("close", big_close),
                         std::make_pair("volume", big_volume));

        amihud_v<double>    am_big { 21, 1e6 };

        df_big.single_act_visit<double, long>("close", "volume", am_big);

        const auto  &rb = am_big.get_result();
        const auto  &db = am_big.get_daily_illiq();

        assert(rb.size() == N);
        assert(std::isnan(db[0]));
        assert(std::isnan(db[1000]));
        for (size_t i : { 1, 2, 999, 1001, 150000, 299999 })  {
            const double    expected {
                1e6 * std::abs(big_close[i] / big_close[i - 1] - 1.0) /
                (big_close[i] * double(big_volume[i]))
            };

            assert(near(db[i], expected));
        }

        double  sum { 0 };

        for (size_t j = 299999 - 20; j <= 299999; ++j)  sum += db[j];
        assert(near(rb[299999], sum / 21.0));
        assert(std::isnan(rb[20]));
        assert(! std::isnan(rb[21]));
    }

    // Real data: IBM
    //
    StrDataFrame    ibm_df;

    try  {
        ibm_df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    amihud_v<double, std::string>   ibm_21 { 21, 1e6 };
    amihud_v<double, std::string>   ibm_5 { 5, 1e6 };

    ibm_df.single_act_visit<double, long>
        ("IBM_Adj_Close", "IBM_Volume", ibm_21);
    ibm_df.single_act_visit<double, long>("IBM_Adj_Close", "IBM_Volume", ibm_5);

    const auto  &i21 = ibm_21.get_result();
    const auto  &i5 = ibm_5.get_result();

    assert(i21.size() == 5031);
    assert(std::isnan(i21[20]));
    assert(near(ibm_21.get_daily_illiq()[1], 7.081846978121279e-05));
    assert(near(ibm_21.get_daily_illiq()[20], 9.954753206478371e-05));
    assert(near(i21[21], 5.650568658964664e-05));
    assert(near(i21[22], 5.7053223329909664e-05));
    assert(near(i21[100], 4.1973095617023975e-05));
    assert(near(i21[2500], 1.0560410420907394e-05));
    assert(near(i21[5030], 2.058261944150584e-05));
    assert(std::isnan(i5[4]));
    assert(near(i5[5], 4.5877021572063764e-05));
    assert(near(i5[6], 3.367369646463122e-05));
    assert(near(i5[5030], 3.1070814714029556e-05));
}

// -----------------------------------------------------------------------------

static void test_CorwinSchultzSpreadVisitor()  {

    std::cout << "\nTesting CorwinSchultzSpreadVisitor{ } ..." << std::endl;

    auto    near = [](double a, double b) -> bool  {
        return (std::abs(a - b) <= 1e-9 * std::abs(b) + 1e-15);
    };

    ULDataFrame                 df;
    StlVecType<unsigned long>   idxvec =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456, 123457,
          123458, 123459, 123460, 123461, 123462, 123463, 123464 };
    StlVecType<double>          high =
        { 101.8, 101.9, 102.6, 103.5, 103.4, 102.4, 104.0, 105.0,
          104.9, 105.3, 106.5, 106.3, 105.6, 106.0, 107.0 };
    StlVecType<double>          low =
        { 99.5, 100.1, 100.2, 101.9, 101.8, 100.9, 101.0, 103.2,
          102.8, 102.9, 104.6, 104.8, 103.9, 103.8, 105.5 };

    df.load_data(std::move(idxvec),
                 std::make_pair("high", high),
                 std::make_pair("low", low));

    cs_spread_v<double> cs_floor;
    cs_spread_v<double> cs_raw { 1, false };
    cs_spread_v<double> cs_roll4 { 4, true };

    df.single_act_visit<double, double>("low", "high", cs_floor);
    df.single_act_visit<double, double>("low", "high", cs_raw);
    df.single_act_visit<double, double>("low", "high", cs_roll4);

    const auto  &sf = cs_floor.get_result();
    const auto  &sr = cs_raw.get_result();
    const auto  &s4 = cs_roll4.get_result();

    assert(sf.size() == 15);
    assert(sr.size() == 15);
    assert(s4.size() == 15);

    // Index 0 has no previous bar
    //
    assert(std::isnan(sf[0]));
    assert(std::isnan(sr[0]));
    for (size_t i = 0; i < 4; ++i)  assert(std::isnan(s4[i]));

    // With the default roll count the result is the raw (floored) estimate
    //
    assert(near(sf[1], 0.012423803886503448));
    assert(near(sf[2], 0.011976659353238734));
    assert(sf[3] == 0.0);
    assert(near(sf[4], 0.013235046770359669));
    assert(sf[5] == 0.0);
    assert(near(sf[6], 0.006081070033822022));
    assert(sf[7] == 0.0);
    assert(near(sf[8], 0.013113794139407497));
    assert(near(sf[9], 0.016029026926238928));
    assert(sf[10] == 0.0);
    assert(near(sf[11], 0.011910779062301086));
    assert(sf[12] == 0.0);
    assert(near(sf[13], 0.013389201299554022));
    assert(sf[14] == 0.0);
    for (size_t i = 1; i < 15; ++i)
        assert(sf[i] >= 0.0);

    // Without flooring the negative estimates are kept
    //
    assert(near(sr[1], 0.012423803886503448));
    assert(near(sr[3], -0.00981724755955304));
    assert(near(sr[5], -0.007254684723046436));
    assert(near(sr[7], -0.011693093347818718));
    assert(near(sr[10], -0.012400091955422925));
    assert(near(sr[12], -0.0030518420808204683));
    assert(near(sr[14], -0.012265804046702482));
    for (size_t i = 1; i < 15; ++i)
        assert(sr[i] <= sf[i] + 1e-15 || sf[i] == sr[i]);

    // The spread getter is the raw, per pair series even when rolling
    //
    for (size_t i = 0; i < 15; ++i)
        assert((std::isnan(cs_roll4.get_spread()[i]) && std::isnan(sf[i])) ||
               cs_roll4.get_spread()[i] == sf[i]);

    // Rolling mean over the last 4 estimates
    //
    assert(near(s4[4], 0.009408877502525462));
    assert(near(s4[5], 0.006302926530899601));
    assert(near(s4[14], 0.006324995090463777));

    // A NaN in a bar spoils the two pairs it belongs to. The rolling mean
    // skips those.
    //
    {
        ULDataFrame df2;
        auto        low2 = low;

        low2[6] = std::numeric_limits<double>::quiet_NaN();
        df2.load_data(StlVecType<unsigned long>{
                          1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15 },
                      std::make_pair("high", high),
                      std::make_pair("low", low2));

        cs_spread_v<double> cs_nan;
        cs_spread_v<double> cs_nan3 { 3, true };

        df2.single_act_visit<double, double>("low", "high", cs_nan);
        df2.single_act_visit<double, double>("low", "high", cs_nan3);

        const auto  &sn = cs_nan.get_result();
        const auto  &s3 = cs_nan3.get_result();

        for (size_t i : { 0, 6, 7 })  assert(std::isnan(sn[i]));
        for (size_t i : { 1, 2, 3, 4, 5, 8, 9, 10, 11, 12, 13, 14 })
            assert(! std::isnan(sn[i]));

        assert(std::isnan(s3[2]));
        assert(near(s3[3], 0.008133487746580728));
        assert(near(s3[5], 0.0044116822567865565));
        assert(near(s3[6], 0.006617523385179834));  // mean of bars 4, 5
        assert(s3[7] == 0.0);                       // only bar 5 is valid
        assert(near(s3[8], 0.013113794139407497));  // only bar 8 valid
        assert(near(s3[9], 0.014571410532823213));
        assert(near(s3[14], 0.004463067099851341));
    }

    // Flat bars (H == L) have no range, hence no spread
    //
    {
        ULDataFrame df3;

        df3.load_data(StlVecType<unsigned long> { 1, 2, 3 },
                      std::make_pair("high", StlVecType<double> { 5, 5, 5 }),
                      std::make_pair("low", StlVecType<double> { 5, 5, 5 }));

        cs_spread_v<double> cs_flat;

        df3.single_act_visit<double, double>("low", "high", cs_flat);
        assert(std::isnan(cs_flat.get_result()[0]));
        assert(cs_flat.get_result()[1] == 0.0);
        assert(cs_flat.get_result()[2] == 0.0);
    }

#ifdef HMDF_SANITY_EXCEPTIONS
    {
        cs_spread_v<double> bad_roll { 15 };
        cs_spread_v<double> zero_roll { 0 };
        bool                thrown { false };

        try  {
            df.single_act_visit<double, double>("low", "high", bad_roll);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);

        thrown = false;
        try  {
            df.single_act_visit<double, double>("low", "high", zero_roll);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);
    }
#endif // HMDF_SANITY_EXCEPTIONS

    // Large data, which takes the multithreaded path
    //
    {
        constexpr size_t    N { 300000 };
        ULDataFrame         df_big;
        StlVecType<double>  big_high(N);
        StlVecType<double>  big_low(N);

        for (size_t i = 0; i < N; ++i)  {
            const double    mid { 50.0 + 10.0 * std::sin(double(i) * 0.001) };
            const double    half { 0.2 + 0.1 * std::abs(std::cos(double(i))) };

            big_high[i] = mid + half;
            big_low[i] = mid - half;
        }

        StlVecType<unsigned long>   big_idx(N);

        std::iota(big_idx.begin(), big_idx.end(), 0UL);
        df_big.load_data(std::move(big_idx),
                         std::make_pair("high", big_high),
                         std::make_pair("low", big_low));

        cs_spread_v<double> cs_big { 1, false };

        df_big.single_act_visit<double, double>("low", "high", cs_big);

        const double    k { 3.0 - 2.0 * std::sqrt(2.0) };

        for (size_t i : { 1, 2, 12345, 150000, 299999 })  {
            const double    hl0 { std::log(big_high[i - 1] / big_low[i - 1]) };
            const double    hl1 { std::log(big_high[i] / big_low[i]) };
            const double    hl2 {
                std::log(std::max(big_high[i - 1], big_high[i]) /
                         std::min(big_low[i - 1], big_low[i]))
            };
            const double    beta { hl0 * hl0 + hl1 * hl1 };
            const double    alpha {
                (std::sqrt(2.0 * beta) - std::sqrt(beta)) / k -
                std::sqrt(hl2 * hl2 / k)
            };
            const double    expected {
                2.0 * (std::exp(alpha) - 1.0) / (1.0 + std::exp(alpha))
            };

            assert(near(cs_big.get_result()[i], expected));
        }
        assert(std::isnan(cs_big.get_result()[0]));
    }

    // Real data: IBM
    //
    StrDataFrame    ibm_df;

    try  {
        ibm_df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    cs_spread_v<double, std::string>    ibm_raw;
    cs_spread_v<double, std::string>    ibm_20 { 20, true };
    cs_spread_v<double, std::string>    ibm_nofloor { 1, false };

    ibm_df.single_act_visit<double, double>("IBM_Low", "IBM_High", ibm_raw);
    ibm_df.single_act_visit<double, double>("IBM_Low", "IBM_High", ibm_20);
    ibm_df.single_act_visit<double, double>("IBM_Low", "IBM_High", ibm_nofloor);

    const auto  &r1 = ibm_raw.get_result();
    const auto  &r20 = ibm_20.get_result();

    assert(r1.size() == 5031);
    assert(std::isnan(r1[0]));
    assert(r1[1] == 0.0);
    assert(near(r1[2], 0.021128136681725255));
    assert(near(r1[100], 0.03321411373260442));
    assert(r1[2500] == 0.0);
    assert(r1[5030] == 0.0);
    assert(std::isnan(r20[19]));
    assert(near(r20[20], 0.009787997883926512));
    assert(near(r20[21], 0.010431282869297226));
    assert(near(r20[2500], 0.002778441510972533));
    assert(near(r20[5030], 0.002521880094260608));
    assert(near(ibm_nofloor.get_result()[1], -0.010531744664658293));

    size_t  neg_cnt { 0 };

    for (size_t i = 1; i < 5031; ++i)
        neg_cnt += ibm_nofloor.get_result()[i] < 0.0 ? 1 : 0;
    assert(neg_cnt == 2249);
}

// -----------------------------------------------------------------------------

static void test_VolumeProfileVisitor()  {

    std::cout << "\nTesting VolumeProfileVisitor{ } ..." << std::endl;

    auto    near = [](double a, double b) -> bool  {
        return (std::abs(a - b) <= 1e-9 * std::abs(b) + 1e-12);
    };

    ULDataFrame                 df;
    StlVecType<unsigned long>   idxvec = { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11 };
    StlVecType<double>          price =
        { 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20 };
    StlVecType<long>            volume =
        { 5, 10, 20, 40, 80, 30, 15, 12, 6, 4, 2 };

    df.load_data(std::move(idxvec),
                 std::make_pair("price", price),
                 std::make_pair("volume", volume));

    // 5 bins of width 2 over [10, 20]: [10, 12), [12, 14), [14, 16),
    // [16, 18) and [18, 20]. The last bin includes the maximum price.
    //
    vol_profile_v<double>   vp { 5, 0.7 };

    df.single_act_visit<double, long>("price", "volume", vp);

    const auto  &prof = vp.get_result();
    const auto  &lev = vp.get_price_levels();

    assert(prof.size() == 5);
    assert(lev.size() == 5);
    assert(prof[0] == 15.0);
    assert(prof[1] == 60.0);
    assert(prof[2] == 110.0);
    assert(prof[3] == 27.0);
    assert(prof[4] == 12.0);
    assert(near(lev[0], 11.0));
    assert(near(lev[1], 13.0));
    assert(near(lev[2], 15.0));
    assert(near(lev[3], 17.0));
    assert(near(lev[4], 19.0));
    assert(near(vp.get_poc_price(), 15.0));

    // Target 156.8. Start with 110 (bin 2). The two bins below hold 75 and the
    // two above 39, so bins 1 and 0 are added: 185 >= 156.8.
    //
    assert(near(vp.get_value_area_low(), 10.0));
    assert(near(vp.get_value_area_high(), 16.0));

    // The volume in the profile adds up to the total volume
    //
    assert(std::accumulate(prof.begin(), prof.end(), 0.0) == 224.0);

    // Value area percentage of 100% covers all the bins. 30% is met by the
    // POC bin alone.
    //
    {
        vol_profile_v<double>   vp_all { 5, 1.0 };
        vol_profile_v<double>   vp_30 { 5, 0.3 };

        df.single_act_visit<double, long>("price", "volume", vp_all);
        df.single_act_visit<double, long>("price", "volume", vp_30);
        assert(near(vp_all.get_value_area_low(), 10.0));
        assert(near(vp_all.get_value_area_high(), 20.0));
        assert(near(vp_30.get_value_area_low(), 14.0));
        assert(near(vp_30.get_value_area_high(), 16.0));
        assert(near(vp_30.get_poc_price(), 15.0));
    }

    // A single bin holds everything
    //
    {
        vol_profile_v<double>   vp_one { 1, 0.7 };

        df.single_act_visit<double, long>("price", "volume", vp_one);
        assert(vp_one.get_result().size() == 1);
        assert(vp_one.get_result()[0] == 224.0);
        assert(near(vp_one.get_price_levels()[0], 15.0));
        assert(near(vp_one.get_poc_price(), 15.0));
        assert(near(vp_one.get_value_area_low(), 10.0));
        assert(near(vp_one.get_value_area_high(), 20.0));
    }

    // Ties for the POC go to the lowest bin
    //
    {
        ULDataFrame df_tie;

        df_tie.load_data(StlVecType<unsigned long>{ 1, 2, 3, 4 },
                         std::make_pair("price",
                                        StlVecType<double>{ 0, 1, 2, 3 }),
                         std::make_pair("volume",
                                        StlVecType<long>{ 7, 3, 3, 7 }));

        vol_profile_v<double>   vp_tie { 2, 0.5 };

        df_tie.single_act_visit<double, long>("price", "volume", vp_tie);
        assert(vp_tie.get_result()[0] == 10.0);
        assert(vp_tie.get_result()[1] == 10.0);
        assert(near(vp_tie.get_poc_price(), 0.75));
    }

    // NaN price, NaN volume and negative volume are skipped, and a skipped
    // observation does not stretch the price range.
    //
    {
        ULDataFrame df2;
        auto        price2 = price;
        auto        volume2 = volume;

        price2[10] = std::numeric_limits<double>::quiet_NaN();  // was 20
        volume2[0] = -3;                                        // was 10
        price2[3] = 13.5;
        df2.load_data(StlVecType<unsigned long>{
                          1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11 },
                      std::make_pair("price", price2),
                      std::make_pair("volume", volume2));

        vol_profile_v<double>   vp2 { 5, 0.7 };

        df2.single_act_visit<double, long>("price", "volume", vp2);

        // Valid prices run over [11, 19] and the width is 1.6
        //
        const auto  &p2 = vp2.get_result();

        assert(near(vp2.get_price_levels()[0], 11.8));
        assert(near(vp2.get_price_levels()[4], 18.2));

        // 13.5 falls in bin 1, and the maximum price 19 is clamped into the
        // last bin.
        //
        assert(p2[0] == 30.0);
        assert(p2[1] == 120.0);
        assert(p2[2] == 30.0);
        assert(p2[3] == 27.0);
        assert(p2[4] == 10.0);
        assert(std::accumulate(p2.begin(), p2.end(), 0.0) == 217.0);
        assert(near(vp2.get_poc_price(), 13.4));
    }

    // No valid observation, or no volume
    //
    {
        ULDataFrame df_nan;

        df_nan.load_data(
            StlVecType<unsigned long>{ 1, 2 },
            std::make_pair("price",
                           StlVecType<double>{
                               std::numeric_limits<double>::quiet_NaN(),
                               std::numeric_limits<double>::quiet_NaN() }),
            std::make_pair("volume", StlVecType<long> { 4, 5 }));

        vol_profile_v<double>   vp_nan { 4, 0.7 };

        df_nan.single_act_visit<double, long>("price", "volume", vp_nan);
        assert(vp_nan.get_result().size() == 4);
        for (auto v : vp_nan.get_result())  assert(v == 0.0);
        assert(std::isnan(vp_nan.get_poc_price()));
        assert(std::isnan(vp_nan.get_value_area_high()));
        assert(std::isnan(vp_nan.get_value_area_low()));

        ULDataFrame df_zero;

        df_zero.load_data(StlVecType<unsigned long>{ 1, 2 },
                          std::make_pair("price", StlVecType<double>{ 1, 2 }),
                          std::make_pair("volume", StlVecType<long>{ 0, 0 }));

        vol_profile_v<double>   vp_zero { 4, 0.7 };

        df_zero.single_act_visit<double, long>("price", "volume", vp_zero);
        assert(std::isnan(vp_zero.get_poc_price()));
        assert(std::isnan(vp_zero.get_value_area_high()));
        assert(std::isnan(vp_zero.get_value_area_low()));
    }

    // All prices equal: the width is zero and all volume is in the first bin
    //
    {
        ULDataFrame df_flat;

        df_flat.load_data(StlVecType<unsigned long>{ 1, 2, 3 },
                          std::make_pair("price",
                                         StlVecType<double>{ 5, 5, 5 }),
                          std::make_pair("volume",
                                         StlVecType<long>{ 1, 2, 3 }));

        vol_profile_v<double>   vp_flat { 4, 0.7 };

        df_flat.single_act_visit<double, long>("price", "volume", vp_flat);
        assert(vp_flat.get_result()[0] == 6.0);
        assert(vp_flat.get_result()[1] == 0.0);
        assert(near(vp_flat.get_poc_price(), 5.0));
        assert(near(vp_flat.get_value_area_low(), 5.0));
        assert(near(vp_flat.get_value_area_high(), 5.0));
    }

#ifdef HMDF_SANITY_EXCEPTIONS
    {
        vol_profile_v<double>   zero_bins { 0, 0.7 };
        vol_profile_v<double>   bad_pct { 5, 1.5 };
        vol_profile_v<double>   zero_pct { 5, 0.0 };
        bool                    thrown { false };

        try  {
            df.single_act_visit<double, long>("price", "volume", zero_bins);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);

        thrown = false;
        try  {
            df.single_act_visit<double, long>("price", "volume", bad_pct);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);

        thrown = false;
        try  {
            df.single_act_visit<double, long>("price", "volume", zero_pct);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);
    }
#endif // HMDF_SANITY_EXCEPTIONS

    // Real data: IBM
    //
    StrDataFrame    ibm_df;

    try  {
        ibm_df.read("IBM.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    vol_profile_v<double, std::string>  ibm_20 { 20, 0.7 };

    ibm_df.single_act_visit<double, long>
        ("IBM_Adj_Close", "IBM_Volume", ibm_20);

    const auto  &ip = ibm_20.get_result();

    assert(ip.size() == 20);
    assert(ip[0] == 231459400.0);
    assert(ip[1] == 610604900.0);
    assert(ip[2] == 3173843100.0);
    assert(ip[19] == 178296100.0);
    assert(std::accumulate(ip.begin(), ip.end(), 0.0) == 30419702800.0);
    assert(near(ibm_20.get_price_levels()[0], 38.64049345));
    assert(near(ibm_20.get_price_levels()[19], 158.07055855000002));
    assert(near(ibm_20.get_poc_price(), 57.49787215));
    assert(near(ibm_20.get_value_area_low(), 41.7833899));
    assert(near(ibm_20.get_value_area_high(), 123.4986976));

    vol_profile_v<double, std::string>  ibm_50 { 50, 0.5 };

    ibm_df.single_act_visit<double, long>
        ("IBM_Adj_Close", "IBM_Volume", ibm_50);
    assert(ibm_50.get_result().size() == 50);
    assert(ibm_50.get_result()[0] == 76784700.0);
    assert(ibm_50.get_result()[25] == 184138700.0);
    assert(near(ibm_50.get_poc_price(), 54.3549757));
    assert(near(ibm_50.get_value_area_low(), 48.0691828));
    assert(near(ibm_50.get_value_area_high(), 85.7839402));
}

// -----------------------------------------------------------------------------

static void test_PairsSpreadVisitor()  {

    std::cout << "\nTesting PairsSpreadVisitor{ } ..." << std::endl;

    const double                nval = std::numeric_limits<double>::quiet_NaN();
    auto                        near =
        [](double a, double b) -> bool  {
            return (std::abs(a - b) < 0.000001);
        };
    ULDataFrame                 df;
    StlVecType<unsigned long>   idxvec(20);

    std::iota(idxvec.begin(), idxvec.end(), 0UL);

    // B is the independent asset and A is roughly 2 * B + 5 + mean reverting
    // noise. The expected values were calculated by an independent brute
    // force implementation of OLS and rolling statistics.
    //
    StlVecType<double>  a =
        { 103.0966, 103.3874, 99.3161, 102.4687, 103.9124, 103.6243, 103.8741,
          103.7796, 103.7974, 102.1705, 103.9823, 104.4696, 105.3045, 105.4812,
          106.3169, 103.9437, 103.2873, 104.0997, 103.4713, 100.5303 };
    StlVecType<double>  b =
        { 49.0483, 49.3369, 47.0613, 48.7363, 49.5022, 49.1518, 48.7774,
          49.142, 48.8208, 48.5497, 49.4138, 50.0315, 49.9545, 49.852, 50.0451,
          49.3082, 48.8237, 49.4816, 49.3251, 47.6758 };
    StlVecType<double>  a_nan =
        { 103.0966, 103.3874, 99.3161, nval, 103.9124, 103.6243, 103.8741,
          103.7796, 103.7974, 102.1705, 103.9823, 104.4696, 105.3045, 105.4812,
          106.3169, nval, 103.2873, 104.0997, 103.4713, 100.5303 };
    StlVecType<double>  b_nan =
        { 49.0483, 49.3369, 47.0613, 48.7363, 49.5022, 49.1518, 48.7774,
          49.142, 48.8208, nval, 49.4138, 50.0315, 49.9545, 49.852, 50.0451,
          nval, 48.8237, 49.4816, 49.3251, 47.6758 };
    StlVecType<double>  b_lead =
        { nval, nval, nval, nval, 49.5022, 49.1518, 48.7774,
          49.142, 48.8208, 48.5497, 49.4138, 50.0315, 49.9545, 49.852, 50.0451,
          49.3082, 48.8237, 49.4816, 49.3251, 47.6758 };
    StlVecType<double>  lin_a;
    StlVecType<double>  lin_b;

    for (int i = 1; i <= 10; ++i)  {
        lin_b.push_back(double(i));
        lin_a.push_back(3.0 * double(i) + 1.0);
    }

    df.load_data(std::move(idxvec),
                 std::make_pair("A", a),
                 std::make_pair("B", b),
                 std::make_pair("A_nan", a_nan),
                 std::make_pair("B_nan", b_nan),
                 std::make_pair("B_lead", b_lead));

    // Static hedge ratio and static z-score
    //
    {
        pairs_spread_v<double>  ps;

        df.single_act_visit<double, double>("A", "B", ps);

        assert(ps.get_result().size() == 20);
        assert(ps.get_spread().size() == 20);
        assert(ps.get_hedge_ratio().size() == 20);
        assert(ps.get_intercept().size() == 20);

        assert(near(ps.get_hedge_ratio()[0], 1.996802));
        assert(near(ps.get_hedge_ratio()[19], 1.996802));
        assert(near(ps.get_intercept()[0], 5.468905));
        assert(near(ps.get_intercept()[19], 5.468905));
        assert(near(ps.get_spread()[0], -0.312066));
        assert(near(ps.get_spread()[11], -0.902322));
        assert(near(ps.get_spread()[19], -0.137755));
        assert(near(ps.get_result()[0], -0.617493));
        assert(near(ps.get_result()[11], -1.785447));
        assert(near(ps.get_result()[19], -0.272579));
    }

    // Rolling hedge ratio (8) and rolling z-score (5). The first hedge ratio
    // is at index 7 and the first z-score is at index 7 + 5 - 1 = 11.
    //
    {
        pairs_spread_v<double>  ps { 8, 5 };

        df.single_act_visit<double, double>("A", "B", ps);

        assert(std::isnan(ps.get_hedge_ratio()[6]));
        assert(std::isnan(ps.get_spread()[6]));
        assert(near(ps.get_hedge_ratio()[7], 1.905081));
        assert(near(ps.get_intercept()[7], 9.879607));
        assert(near(ps.get_spread()[7], 0.280486));
        assert(near(ps.get_hedge_ratio()[19], 2.239100));
        assert(near(ps.get_intercept()[19], -6.351751));
        assert(near(ps.get_spread()[19], 0.131157));

        for (std::size_t i = 0; i < 11; ++i)
            assert(std::isnan(ps.get_result()[i]));
        assert(near(ps.get_result()[11], -0.527821));
        assert(near(ps.get_result()[12], 0.694730));
        assert(near(ps.get_result()[19], 0.653011));

        // Chain the spread into the half-life visitor. The first spread is at
        // index 7, so the first half-life with a 12 bar window is at index
        // 7 + 12 - 1 = 18.
        //
        df.load_column("rolling_spread", std::move(ps.get_spread()));

        half_life_v<double> hl { 12 };

        df.single_act_visit<double>("rolling_spread", hl);
        for (std::size_t i = 0; i < 18; ++i)
            assert(std::isnan(hl.get_result()[i]));
        assert(near(hl.get_ar_coefficient()[18], 0.129776));
        assert(near(hl.get_result()[18], 0.339454));
        assert(near(hl.get_ar_coefficient()[19], 0.062132));
        assert(near(hl.get_result()[19], 0.249469));
    }

    // Static hedge ratio and rolling z-score (6)
    //
    {
        pairs_spread_v<double>  ps { 0, 6 };

        df.single_act_visit<double, double>("A", "B", ps);

        assert(near(ps.get_hedge_ratio()[0], 1.996802));
        assert(std::isnan(ps.get_result()[4]));
        assert(near(ps.get_result()[5], 1.413042));
        assert(near(ps.get_result()[10], -0.815611));
        assert(near(ps.get_result()[19], -0.436606));
    }

    // Rolling hedge ratio (8) and static z-score
    //
    {
        pairs_spread_v<double>  ps { 8, 0 };

        df.single_act_visit<double, double>("A", "B", ps);

        assert(std::isnan(ps.get_result()[6]));
        assert(near(ps.get_result()[7], 0.312660));
        assert(near(ps.get_result()[10], -0.486192));
        assert(near(ps.get_result()[19], -0.038217));
    }

    // Biased (population) standard deviation
    //
    {
        pairs_spread_v<double>  ps { 8, 5, false, true };

        df.single_act_visit<double, double>("A", "B", ps);

        assert(near(ps.get_result()[11], -0.590122));
        assert(near(ps.get_result()[19], 0.730088));
    }

    // Log prices
    //
    {
        pairs_spread_v<double>  ps { 0, 0, true };

        df.single_act_visit<double, double>("A", "B", ps);

        assert(near(ps.get_hedge_ratio()[0], 0.947184));
        assert(near(ps.get_intercept()[0], 0.951478));
        assert(near(ps.get_spread()[0], -0.003017));
        assert(near(ps.get_result()[0], -0.621754));
        assert(near(ps.get_result()[11], -1.769655));
        assert(near(ps.get_result()[19], -0.276442));
    }

    // NaNs in the middle: Pairs with a NaN are skipped
    //
    {
        pairs_spread_v<double>  ps_stat;
        pairs_spread_v<double>  ps_roll { 6, 4 };

        df.single_act_visit<double, double>("A_nan", "B_nan", ps_stat);
        df.single_act_visit<double, double>("A_nan", "B_nan", ps_roll);

        assert(near(ps_stat.get_hedge_ratio()[0], 1.969178));
        assert(near(ps_stat.get_intercept()[0], 6.858460));
        assert(near(ps_stat.get_spread()[0], -0.346672));
        assert(std::isnan(ps_stat.get_spread()[3]));
        assert(std::isnan(ps_stat.get_spread()[9]));
        assert(std::isnan(ps_stat.get_spread()[15]));
        assert(std::isnan(ps_stat.get_result()[3]));
        assert(near(ps_stat.get_result()[0], -0.641810));
        assert(near(ps_stat.get_result()[11], -1.684295));
        assert(near(ps_stat.get_result()[19], -0.389293));

        assert(std::isnan(ps_roll.get_hedge_ratio()[4]));
        assert(near(ps_roll.get_hedge_ratio()[5], 1.888481));
        assert(near(ps_roll.get_intercept()[5], 10.471512));
        assert(std::isnan(ps_roll.get_spread()[9]));
        assert(near(ps_roll.get_spread()[19], 0.127604));
        for (std::size_t i = 0; i < 8; ++i)
            assert(std::isnan(ps_roll.get_result()[i]));
        assert(near(ps_roll.get_result()[10], 1.106335));
        assert(near(ps_roll.get_result()[19], 1.073855));
    }

    // Leading NaNs: The first window starts at the first valid bar, so there
    // are no partially filled windows. First hedge ratio is at 4 + 5 - 1 = 8.
    // First spread is at 8 and first z-score is at 8 + 3 - 1 = 10.
    //
    {
        pairs_spread_v<double>  ps { 5, 3 };

        df.single_act_visit<double, double>("A", "B_lead", ps);

        for (std::size_t i = 0; i < 8; ++i)  {
            assert(std::isnan(ps.get_hedge_ratio()[i]));
            assert(std::isnan(ps.get_spread()[i]));
        }
        for (std::size_t i = 0; i < 10; ++i)
            assert(std::isnan(ps.get_result()[i]));

        assert(near(ps.get_hedge_ratio()[8], 0.034140));
        assert(near(ps.get_intercept()[8], 102.122009));
        assert(near(ps.get_hedge_ratio()[9], 1.855644));
        assert(near(ps.get_result()[10], 0.104707));
        assert(near(ps.get_result()[11], 0.656370));
        assert(near(ps.get_hedge_ratio()[19], 1.928733));
        assert(near(ps.get_intercept()[19], 8.707309));
        assert(near(ps.get_spread()[19], -0.130876));
        assert(near(ps.get_result()[19], 1.130290));
    }

    // Perfect linear relationship: A = 3 * B + 1
    //
    {
        ULDataFrame df_lin;
        StlVecType<unsigned long>   lin_idx(10);

        std::iota(lin_idx.begin(), lin_idx.end(), 0UL);
        df_lin.load_data(std::move(lin_idx),
                         std::make_pair("A", lin_a),
                         std::make_pair("B", lin_b));

        pairs_spread_v<double>  ps;

        df_lin.single_act_visit<double, double>("A", "B", ps);
        for (std::size_t i = 0; i < 10; ++i)  {
            assert(std::abs(ps.get_hedge_ratio()[i] - 3.0) < 0.000000001);
            assert(std::abs(ps.get_intercept()[i] - 1.0) < 0.000000001);
            assert(std::abs(ps.get_spread()[i]) < 0.000000001);
        }

        // B constant: there is no slope
        //
        ULDataFrame df_flat;

        df_flat.load_data(StlVecType<unsigned long>{ 0, 1, 2, 3, 4 },
                          std::make_pair("A",
                                         StlVecType<double>{ 1, 2, 3, 4, 5 }),
                          std::make_pair("B",
                                         StlVecType<double>{ 7, 7, 7, 7, 7 }));

        pairs_spread_v<double>  ps_flat;

        df_flat.single_act_visit<double, double>("A", "B", ps_flat);
        for (std::size_t i = 0; i < 5; ++i)  {
            assert(std::isnan(ps_flat.get_hedge_ratio()[i]));
            assert(std::isnan(ps_flat.get_spread()[i]));
            assert(std::isnan(ps_flat.get_result()[i]));
        }
    }

    // Re-using a visitor must not leak the previous run
    //
    {
        pairs_spread_v<double>  ps;

        df.single_act_visit<double, double>("A", "B", ps);
        df.single_act_visit<double, double>("A_nan", "B_nan", ps);
        assert(ps.get_result().size() == 20);
        assert(near(ps.get_hedge_ratio()[0], 1.969178));
    }

#ifdef HMDF_SANITY_EXCEPTIONS
    {
        pairs_spread_v<double>  bad_hedge { 2, 0 };
        pairs_spread_v<double>  big_hedge { 21, 0 };
        pairs_spread_v<double>  bad_z { 0, 1 };
        bool                    thrown { false };

        try  {
            df.single_act_visit<double, double>("A", "B", bad_hedge);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);

        thrown = false;
        try  {
            df.single_act_visit<double, double>("A", "B", big_hedge);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);

        thrown = false;
        try  {
            df.single_act_visit<double, double>("A", "B", bad_z);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);
    }
#endif // HMDF_SANITY_EXCEPTIONS
}

// -----------------------------------------------------------------------------

static void test_HalfLifeVisitor()  {

    std::cout << "\nTesting HalfLifeVisitor{ } ..." << std::endl;

    const double                nval = std::numeric_limits<double>::quiet_NaN();
    auto                        near = [](double a, double b) -> bool  {
        return (std::abs(a - b) < 0.000001);
    };
    ULDataFrame                 df;
    StlVecType<unsigned long>   idxvec(30);

    std::iota(idxvec.begin(), idxvec.end(), 0UL);

    // Noisy AR(1) with phi = 0.8. The expected values were calculated by an
    // independent brute force implementation of OLS.
    //
    StlVecType<double>  s =
        { 1.5, 1.2412, 0.7608, 0.6339, 0.8502, -0.1982, 0.6836, 0.318,
          -0.0438, -0.5585, 0.0191, 0.3527, 0.9044, 1.1701, 1.0676, 1.0183,
          1.2823, 0.587, 0.4467, 0.5483, 0.2123, 0.5307, 0.2485, 0.5352,
          0.4985, 0.63, -0.2548, -0.634, 0.1651, 0.2211 };
    StlVecType<double>  s_nan =
        { 1.5, 1.2412, 0.7608, 0.6339, 0.8502, -0.1982, 0.6836, nval, nval,
          -0.5585, 0.0191, 0.3527, 0.9044, 1.1701, 1.0676, 1.0183, 1.2823,
          0.587, 0.4467, 0.5483, 0.2123, 0.5307, 0.2485, 0.5352, 0.4985,
          0.63, -0.2548, -0.634, 0.1651, 0.2211 };
    StlVecType<double>  half;       // 64, 32, 16, ... exactly phi = 0.5
    StlVecType<double>  explosive;  // 1.1 ^ t
    StlVecType<double>  alternating;
    StlVecType<double>  short_col { 1.0, 0.5, 0.25 };

    for (int i = 0; i < 12; ++i)  {
        half.push_back(64.0 * std::pow(0.5, i));
        explosive.push_back(std::pow(1.1, i));
        alternating.push_back((i % 2) ? -1.0 : 1.0);
    }

    df.load_data(std::move(idxvec),
                 std::make_pair("s", s),
                 std::make_pair("s_nan", s_nan));

    // Full sample: The same value for every bar
    //
    {
        half_life_v<double> hl;

        df.single_act_visit<double>("s", hl);
        assert(hl.get_result().size() == 30);
        assert(hl.get_ar_coefficient().size() == 30);
        for (std::size_t i = 0; i < 30; ++i)  {
            assert(near(hl.get_ar_coefficient()[i], 0.555125));
            assert(near(hl.get_result()[i], 1.177694));
        }

        half_life_v<double> hl_nan;

        df.single_act_visit<double>("s_nan", hl_nan);
        for (std::size_t i = 0; i < 30; ++i)  {
            assert(near(hl_nan.get_ar_coefficient()[i], 0.496310));
            assert(near(hl_nan.get_result()[i], 0.989428));
        }
    }

    // Rolling. The first result is at index 12 - 1 = 11.
    //
    {
        half_life_v<double> hl { 12 };

        df.single_act_visit<double>("s", hl);
        for (std::size_t i = 0; i < 11; ++i)  {
            assert(std::isnan(hl.get_result()[i]));
            assert(std::isnan(hl.get_ar_coefficient()[i]));
        }
        assert(near(hl.get_ar_coefficient()[11], 0.462109));
        assert(near(hl.get_result()[11], 0.897912));
        assert(near(hl.get_ar_coefficient()[14], 0.488436));
        assert(near(hl.get_result()[14], 0.967344));
        assert(near(hl.get_ar_coefficient()[20], 0.546849));
        assert(near(hl.get_result()[20], 1.148389));
        assert(near(hl.get_ar_coefficient()[29], 0.347656));
        assert(near(hl.get_result()[29], 0.656054));

        // The same, but with a gap of two NaNs at indices 7 and 8. Windows
        // that don't include the gap are not affected.
        //
        half_life_v<double> hl_nan { 12 };

        df.single_act_visit<double>("s_nan", hl_nan);
        for (std::size_t i = 0; i < 11; ++i)
            assert(std::isnan(hl_nan.get_result()[i]));
        assert(near(hl_nan.get_ar_coefficient()[11], 0.337889));
        assert(near(hl_nan.get_result()[11], 0.638823));
        assert(near(hl_nan.get_ar_coefficient()[14], 0.369196));
        assert(near(hl_nan.get_result()[14], 0.695633));
        assert(near(hl_nan.get_result()[20], hl.get_result()[20]));
        assert(near(hl_nan.get_result()[29], hl.get_result()[29]));
    }

    // Exact cases
    //
    {
        ULDataFrame df_ex;
        StlVecType<unsigned long>   idx12(12);

        std::iota(idx12.begin(), idx12.end(), 0UL);
        df_ex.load_data(std::move(idx12),
                        std::make_pair("half", half),
                        std::make_pair("explosive", explosive),
                        std::make_pair("alternating", alternating));

        // phi = 0.5 --> half-life of exactly 1 bar
        //
        half_life_v<double> hl_half;

        df_ex.single_act_visit<double>("half", hl_half);
        for (std::size_t i = 0; i < 12; ++i)  {
            assert(std::abs(hl_half.get_ar_coefficient()[i] - 0.5) < 1e-9);
            assert(std::abs(hl_half.get_result()[i] - 1.0) < 1e-9);
        }

        half_life_v<double> hl_half_roll { 6 };

        df_ex.single_act_visit<double>("half", hl_half_roll);
        for (std::size_t i = 0; i < 5; ++i)
            assert(std::isnan(hl_half_roll.get_result()[i]));
        for (std::size_t i = 5; i < 12; ++i)
            assert(std::abs(hl_half_roll.get_result()[i] - 1.0) < 1e-9);

        // phi >= 1: it doesn't mean revert
        //
        half_life_v<double> hl_exp;

        df_ex.single_act_visit<double>("explosive", hl_exp);
        for (std::size_t i = 0; i < 12; ++i)  {
            assert(std::abs(hl_exp.get_ar_coefficient()[i] - 1.1) < 1e-9);
            assert(std::isinf(hl_exp.get_result()[i]));
            assert(hl_exp.get_result()[i] > 0);
        }

        // phi <= 0: Oscillating, half-life is not defined
        //
        half_life_v<double> hl_alt;

        df_ex.single_act_visit<double>("alternating", hl_alt);
        for (std::size_t i = 0; i < 12; ++i)  {
            assert(std::abs(hl_alt.get_ar_coefficient()[i] + 1.0) < 1e-9);
            assert(std::isnan(hl_alt.get_result()[i]));
        }
    }

    // phi = 0.9 --> half-life = -ln(2) / ln(0.9) = 6.578813
    //
    {
        ULDataFrame df_slow;
        StlVecType<unsigned long>   idx(15);

        std::iota(idx.begin(), idx.end(), 0UL);
        df_slow.load_data(std::move(idx),
                          std::make_pair("slow", StlVecType<double>{
                              100.0, 90.0, 81.0, 72.9, 65.61, 59.049,
                              53.1441, 47.82969, 43.046721, 38.7420489,
                              34.86784401, 31.381059609, 28.2429536481,
                              25.41865828329, 22.876792454961 }));

        half_life_v<double> hl;

        df_slow.single_act_visit<double>("slow", hl);
        for (std::size_t i = 0; i < 15; ++i)  {
            assert(std::abs(hl.get_ar_coefficient()[i] - 0.9) < 1e-9);
            assert(std::abs(hl.get_result()[i] - 6.578813478960585) < 1e-6);
        }
    }

    // Too few valid pairs: All NaN
    //
    {
        ULDataFrame df_few;

        df_few.load_data(StlVecType<unsigned long>{ 0, 1, 2, 3, 4, 5 },
                         std::make_pair("s",
                             StlVecType<double>{
                                 nval, nval, nval, nval, 1.0, 2.0 }));

        half_life_v<double> hl;

        df_few.single_act_visit<double>("s", hl);
        for (std::size_t i = 0; i < 6; ++i)
            assert(std::isnan(hl.get_result()[i]));
    }

    // Re-using a visitor must not leak the previous run
    //
    {
        half_life_v<double> hl { 12 };

        df.single_act_visit<double>("s", hl);
        df.single_act_visit<double>("s_nan", hl);
        assert(hl.get_result().size() == 30);
        assert(near(hl.get_result()[14], 0.695633));
    }

#ifdef HMDF_SANITY_EXCEPTIONS
    {
        half_life_v<double> bad_roll { 3 };
        half_life_v<double> big_roll { 31 };
        bool                thrown { false };

        try  {
            df.single_act_visit<double>("s", bad_roll);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);

        thrown = false;
        try  {
            df.single_act_visit<double>("s", big_roll);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);

        // Column too short for the full-sample regression
        //
        ULDataFrame df_short;

        df_short.load_data(StlVecType<unsigned long>{ 0, 1, 2 },
                           std::make_pair("s", short_col));

        half_life_v<double> hl;

        thrown = false;
        try  {
            df_short.single_act_visit<double>("s", hl);
        }
        catch (const DataFrameError &)  { thrown = true; }
        assert(thrown);
    }
#endif // HMDF_SANITY_EXCEPTIONS
}

// -----------------------------------------------------------------------------

static void test_join_2()  {

    std::cout << "\nTesting join_2( ) ..." << std::endl;

    std::mt19937_64     g { 5 };
    const size_t        n { 300000 }, m { 280000 };
    std::vector<double> lk(n), rk(m);

    for (auto &x : lk)  x = double(g() % 350000);
    for (auto &x : rk)  x = double(g() % 350000);

    ULDataFrame                 l, r;
    std::vector<unsigned long>  li(n), ri(m);

    for (size_t i { 0 }; i < n; ++i)  li[i] = i;
    for (size_t i { 0 }; i < m; ++i)  ri[i] = i;

    l.load_index(std::move(li));
    r.load_index(std::move(ri));

    std::vector<long>   a(n), b(m);
    std::vector<double> av(n), bv(m);

    for (size_t i { 0 }; i < n; ++i)  {
        a[i] = i + 1;
        av[i] = i + 1;
    }
    for (size_t i { 0 }; i < m; ++i)  {
        b[i] = i + 1;
        bv[i] = -double(i + 1);
    }

    l.load_column<long>("lid", std::move(a));
    l.load_column<double>("v", std::move(av));
    l.load_column<double>("k", std::vector<double>(lk));
    r.load_column<long>("rid", std::move(b));
    r.load_column<double>("v", std::move(bv));
    r.load_column<double>("k", std::vector<double>(rk));

    std::map<double, std::vector<long>> rm, lm;

    for (size_t j { 0 }; j < m; ++j)  rm[rk[j]].push_back(j + 1);
    for (size_t i { 0 }; i < n; ++i)  lm[lk[i]].push_back(i + 1);

    for (auto jp : { join_policy::inner_join,
                    join_policy::left_join,
                    join_policy::right_join,
                    join_policy::left_right_join }) {
        auto                                 res {
            l.join_by_column<ULDataFrame, double, long, double>(r, "k", jp)
        };
        const bool                           kl {
            jp == join_policy::left_join || jp == join_policy::left_right_join
        };
        bool                                 kr {
            jp == join_policy::right_join || jp == join_policy::left_right_join
        };
        std::vector<std::pair<long,long>>   exp, got;

        for (size_t i { 0 }; i < n; ++i)  {
            auto    it { rm.find(lk[i]) };

            if (it != rm.end())  {
                for (long x: it->second)
                    exp.emplace_back(i + 1, x);
            }
            else if (kl)
                exp.emplace_back(i + 1, 0);
        }
        if (kr)  {
            for (size_t j { 0 }; j< m; ++j)
                if (! lm.count(rk[j]))
                    exp.emplace_back(0, j + 1);
        }
        std::sort(exp.begin(), exp.end());

        const auto  &lid { res.get_column<long>("lid") };
        const auto  &rid { res.get_column<long>("rid") };
        const auto  &kc  { res.get_column<double>("k") };
        size_t      bad { 0 };

        for (size_t i { 0 }; i < lid.size(); ++i)  {
            got.emplace_back(lid[i], rid[i]);

            double  key { lid[i] ? lk[lid[i] - 1] : rk[rid[i] - 1] };

            if (kc[i] != key)  bad += 1;
        }
        std::sort(got.begin(), got.end());

        assert(got == exp);
        assert(! bad);
    }

    auto    pred =
        [](const unsigned long &a, const unsigned long &b)  {
            return (a % 3 == 0)
                        ? gen_join_type::include_both
                        : (b % 5 == 0
                               ? gen_join_type::include_left
                               : gen_join_type::no_match);
        };
    auto    res {
        l.gen_join<ULDataFrame, decltype(pred), long, double>(r, pred)
    };
    size_t  cnt { 0 };

    for (size_t i { 0 }; i < m; ++i)
        cnt += (i % 3 == 0) || (i % 5 == 0);
    assert(res.get_index().size() == cnt);
}

// ----------------------------------------------------------------------------

// Helpers for test_pivot_unpivot_stress()
//
template<typename T>
static bool
pvt_stress_same_(const T &lhs, const T &rhs)  {

    if constexpr (std::is_floating_point_v<T>)
        return ((std::isnan(lhs) && std::isnan(rhs)) || lhs == rhs);
    else
        return (lhs == rhs);
}

// -------------------------------------

template<typename T>
static T
pvt_stress_make_val_(std::mt19937_64 &gen)  {

    if constexpr (std::is_same_v<T, std::string>)
        return ("s" + std::to_string(gen() % 100000));
    else if constexpr (std::is_floating_point_v<T>)
        return (T(gen() % 1000000) / 8.0);
    else
        return (T(gen() % 1000000));
}

// -------------------------------------

template<typename IDX>
static IDX
pvt_stress_make_idx_(std::size_t i)  {

    if constexpr (std::is_same_v<IDX, std::string>)  // Longer than SSO
        return ("row_with_a_fairly_long_name_to_defeat_SSO_" +
                std::to_string(i));
    else
        return (IDX(i * 3 + 1));
}

// -------------------------------------

// unpivot() against a hand-written reference
//
template<typename IDX, typename VAR_T, typename VAL_T>
static void
pvt_stress_unpivot_(std::mt19937_64 &gen,
                    std::size_t rows,
                    std::size_t nvals,
                    bool explicit_names,
                    bool short_cols)  {

    using DF = StdDataFrame<IDX>;

    DF                              df;
    std::vector<IDX>                idx;
    std::vector<VAR_T>              pvt;
    std::vector<std::vector<VAL_T>> vals(nvals);
    std::vector<std::string>        names;
    std::vector<std::string>        other;  // Not a VAL_T column

    for (std::size_t i = 0; i < rows; ++i)  {
        idx.push_back(pvt_stress_make_idx_<IDX>(i));
        other.push_back("o" + std::to_string(i));
    }

    std::size_t pvt_len = rows;

    if (short_cols && rows > 2)  pvt_len = rows - 1 - gen() % 2;
    for (std::size_t i = 0; i < pvt_len; ++i)
        pvt.push_back(pvt_stress_make_val_<VAR_T>(gen));
    for (std::size_t c = 0; c < nvals; ++c)  {
        std::size_t len = rows;

        if (short_cols && rows > 3)  len = rows - gen() % 3;
        if (len == 0)  len = 1;  // Empty columns are skipped by implicit list
        if (len > rows)  len = rows;
        for (std::size_t i = 0; i < len; ++i)
            vals[c].push_back(pvt_stress_make_val_<VAL_T>(gen));
        names.push_back("v" + std::to_string(c));
    }

    df.load_index(std::vector<IDX>(idx));
    df.template load_column<VAR_T>("pvt",
                                   std::vector<VAR_T>(pvt),
                                   nan_policy::dont_pad_with_nans);
    for (std::size_t c = 0; c < nvals; ++c)
        df.template load_column<VAL_T>(names[c].c_str(),
                                       std::vector<VAL_T>(vals[c]),
                                       nan_policy::dont_pad_with_nans);
    df.template load_column<std::string>("other",
                                         std::vector<std::string>(other),
                                         nan_policy::dont_pad_with_nans);

    const auto                  info_before =
        df.template get_columns_info<std::string, double, int>();
    std::vector<const char *>   req;

    if (explicit_names)  for (auto &n : names)  req.push_back(n.c_str());

    const auto  res = df.template unpivot<VAR_T, VAL_T>("pvt", std::move(req));

    // The source DataFrame must not change (no phantom columns)
    //
    const auto  info_after =
        df.template get_columns_info<std::string, double, int>();

    assert((info_before.size() == info_after.size()));

    std::vector<IDX>            eidx;
    std::vector<VAR_T>          epvt;
    std::vector<std::string>    evar;
    std::vector<VAL_T>          eval;

    for (std::size_t c = 0; c < nvals; ++c)
        for (std::size_t i = 0; i < rows; ++i)  {
            eidx.push_back(idx[i]);
            epvt.push_back(i < pvt.size() ? pvt[i] : get_nan<VAR_T>());
            evar.push_back(names[c]);
            eval.push_back(i < vals[c].size() ? vals[c][i]
                                              : get_nan<VAL_T>());
        }

    assert((res.get_index() == eidx));

    const auto  &rp = res.template get_column<VAR_T>("pvt");
    const auto  &rv = res.template get_column<std::string>("variable");
    const auto  &rl = res.template get_column<VAL_T>("values");

    assert((rp.size() == eidx.size()));
    assert((rv.size() == eidx.size()));
    assert((rl.size() == eidx.size()));
    for (std::size_t i = 0; i < eidx.size(); ++i)  {
        assert((pvt_stress_same_(rp[i], epvt[i])));
        assert((rv[i] == evar[i]));
        assert((pvt_stress_same_(rl[i], eval[i])));
    }
    assert((res.template get_columns_info<std::string, double, int>().size() ==
            3));
}

// -------------------------------------

// pivot() against a hand-written reference. R rows, C names, nvals value
// columns.
//
template<typename IDX, typename VAL_T>
static void
pvt_stress_pivot_(std::mt19937_64 &gen,
                  std::size_t R,
                  std::size_t C,
                  std::size_t nvals)  {

    using DF = StdDataFrame<IDX>;

    DF                              df;
    std::vector<IDX>                idx;
    std::vector<std::string>        nm;
    std::vector<std::vector<VAL_T>> vals(nvals);
    std::vector<std::string>        vnames;
    const std::size_t               n = R * C;

    for (std::size_t i = 0; i < n; ++i)  {
        idx.push_back(pvt_stress_make_idx_<IDX>(i));
        nm.push_back("name_" + std::to_string(i / R));
    }
    for (std::size_t h = 0; h < nvals; ++h)  {
        for (std::size_t i = 0; i < n; ++i)
            vals[h].push_back(pvt_stress_make_val_<VAL_T>(gen));
        vnames.push_back("val" + std::to_string(h));
    }

    df.load_index(std::vector<IDX>(idx));
    df.template load_column<std::string>("names",
                                         std::vector<std::string>(nm));
    for (std::size_t h = 0; h < nvals; ++h)
        df.template load_column<VAL_T>(vnames[h].c_str(),
                                       std::vector<VAL_T>(vals[h]));

    std::vector<const char *>   req;

    for (auto &v : vnames)  req.push_back(v.c_str());

#ifdef HMDF_SANITY_EXCEPTIONS
    if (n <= 1)  return;  // pivot() rejects a names column of one row
#endif // HMDF_SANITY_EXCEPTIONS

    const auto  res = df.template pivot<VAL_T>("names", std::move(req));

    assert((res.get_index().size() == R));
    for (std::size_t j = 0; j < R; ++j)
        assert((res.get_index()[j] == idx[j]));

    for (std::size_t c = 0; c < C; ++c)
        for (std::size_t h = 0; h < nvals; ++h)  {
            std::string cname = "name_" + std::to_string(c);

            if (nvals > 1)  cname += "_" + vnames[h];

            const auto  &col = res.template get_column<VAL_T>(cname.c_str());

            assert((col.size() == R));
            for (std::size_t j = 0; j < R; ++j)
                assert((pvt_stress_same_(col[j], vals[h][c * R + j])));
        }
    assert((res.template get_columns_info<VAL_T>().size() == C * nvals));
}

// -------------------------------------

// unpivot() followed by pivot() must give back the original value columns
//
template<typename IDX, typename VAL_T>
static void
pvt_stress_round_trip_(std::mt19937_64 &gen,
                       std::size_t rows,
                       std::size_t nvals)  {

    using DF = StdDataFrame<IDX>;

    DF                              df;
    std::vector<IDX>                idx;
    std::vector<std::string>        day;
    std::vector<std::string>        names;
    std::vector<std::vector<VAL_T>> vals(nvals);

    for (std::size_t i = 0; i < rows; ++i)  {
        idx.push_back(pvt_stress_make_idx_<IDX>(i));
        day.push_back("d" + std::to_string(i));
    }
    df.load_index(std::vector<IDX>(idx));
    df.template load_column<std::string>("day", std::vector<std::string>(day));
    for (std::size_t c = 0; c < nvals; ++c)  {
        names.push_back("C" + std::to_string(c));
        for (std::size_t i = 0; i < rows; ++i)
            vals[c].push_back(pvt_stress_make_val_<VAL_T>(gen));
        df.template load_column<VAL_T>(names[c].c_str(),
                                       std::vector<VAL_T>(vals[c]));
    }

#ifdef HMDF_SANITY_EXCEPTIONS
    if (rows * nvals <= 1)  return;
#endif // HMDF_SANITY_EXCEPTIONS

    const auto  lng = df.template unpivot<std::string, VAL_T>("day");
    const auto  wide = lng.template pivot<VAL_T>("variable", { "values" });

    assert((wide.get_index() == idx));
    for (std::size_t c = 0; c < nvals; ++c)  {
        const auto  &col = wide.template get_column<VAL_T>(names[c].c_str());

        assert((col.size() == rows));
        for (std::size_t i = 0; i < rows; ++i)
            assert((pvt_stress_same_(col[i], vals[c][i])));
    }
}

// ----------------------------------------------------------------------------

static void test_pivot_unpivot_stress()  {

    std::cout << "\nTesting pivot/unpivot stress ..." << std::endl;

    std::mt19937_64 gen(12345);

    for (int it = 0; it < 500; ++it)  {
        const std::size_t   rows = gen() % 40;
        const std::size_t   nv = 1 + gen() % 5;
        const bool          ex = gen() % 2;
        const bool          sh = gen() % 2;

        switch (gen() % 6)  {
        case 0:
            pvt_stress_unpivot_<unsigned long, std::string, double>
                (gen, rows, nv, ex, sh);
            break;
        case 1:
            pvt_stress_unpivot_<unsigned long, int, double>
                (gen, rows, nv, ex, sh);
            break;
        case 2:
            pvt_stress_unpivot_<std::string, std::string, int>
                (gen, rows, nv, ex, sh);
            break;
        case 3:
            pvt_stress_unpivot_<unsigned long, double, int>
                (gen, rows, nv, ex, sh);
            break;
        case 4:
            pvt_stress_unpivot_<int, std::string, double>
                (gen, rows, nv, ex, sh);
            break;
        default:
            pvt_stress_unpivot_<std::string, int, double>
                (gen, rows, nv, ex, sh);
            break;
        }

        const std::size_t   R = 1 + gen() % 30;
        const std::size_t   C = 1 + gen() % 8;
        const std::size_t   nvp = 1 + gen() % 4;

        switch (gen() % 3)  {
        case 0:
            pvt_stress_pivot_<unsigned long, double>(gen, R, C, nvp); break;
        case 1:
            pvt_stress_pivot_<std::string, int>(gen, R, C, nvp); break;
        default:
            pvt_stress_pivot_<int, double>(gen, R, C, nvp); break;
        }

        if (gen() % 2)
            pvt_stress_round_trip_<unsigned long, double>
                (gen, 1 + gen() % 50, 1 + gen() % 6);
        else
            pvt_stress_round_trip_<std::string, int>
                (gen, 1 + gen() % 50, 1 + gen() % 6);
    }

    // High volume
    //
    pvt_stress_unpivot_<unsigned long, std::string, double>
        (gen, 100000, 6, true, true);
    pvt_stress_unpivot_<unsigned long, std::string, double>
        (gen, 100000, 6, false, false);
    pvt_stress_pivot_<unsigned long, double>(gen, 50000, 12, 1);
    pvt_stress_pivot_<unsigned long, double>(gen, 20000, 6, 3);
    pvt_stress_round_trip_<unsigned long, double>(gen, 100000, 8);

    // pivot() must reject malformed names columns when sanity checks are on
    //
#ifdef HMDF_SANITY_EXCEPTIONS
    auto    build = [](std::vector<std::string> nm) -> ULDataFrame  {
                ULDataFrame                 df;
                std::vector<unsigned long>  idx;
                std::vector<double>         v;

                for (std::size_t i = 0; i < nm.size(); ++i)  {
                    idx.push_back(i);
                    v.push_back(double(i));
                }
                df.load_index(std::move(idx));
                df.load_column<std::string>("n", std::move(nm));
                df.load_column<double>("v", std::move(v));
                return (df);
            };
    auto    throws = [](const ULDataFrame &df) -> bool  {
                try  { const auto   r = df.pivot<double>("n", { "v" }); }
                catch (const NotFeasible &)  { return (true); }
                return (false);
            };

    assert((throws(build({ "x", "x", "y", "y", "y" }))));  // Unequal blocks
    assert((throws(build({ "x", "x", "y", "y", "z", "z", "w" }))));
    assert((throws(build({ "x", "x", "y", "y", "x", "x" }))));  // Repeat
    assert((throws(build({ "x", "y", "x", "y" }))));  // Interleaved
    assert((throws(build({ "x" }))));  // Too short
#endif // HMDF_SANITY_EXCEPTIONS
}

// -----------------------------------------------------------------------------

static void test_empty_view()  {

    std::cout << "\nTesting empty_view ..." << std::endl;

    ULDataFrame df;

    df.load_data(std::vector<unsigned long>{},
                 std::make_pair("c", std::vector<double>{}));

    const auto  &cdf { df };
    auto        v { df.get_view<double>({ "c" }) };
    auto        cv { cdf.get_view<double>({ "c" }) };

    assert(v.get_index().empty() && cv.get_index().empty());
    assert(v.get_column<double>("c").empty() &&
           cv.get_column<double>("c").empty());

    ULDataFrame o;

    o.load_data(std::vector<unsigned long>{ 1, 2 },
                std::make_pair("c", std::vector<double>{ 1, 2 }));

    auto    f = [](const double &a, const double &b) { return (a + b); };

    assert(df.combine<double>("c", v, f).empty());
    assert(o.combine<double>("c", v, f).empty());

    auto    vv { v.get_view<double>({ "c" }) };   // view of an empty view

    assert(vv.get_column<double>("c").empty());
}

// -----------------------------------------------------------------------------

struct HVTracked  {

    inline static int   live_count { 0 };
    int                 val { 0 };

    explicit HVTracked(int v = 0) : val(v)  { ++live_count; }
    HVTracked(const HVTracked &other) : val(other.val)  { ++live_count; }
    HVTracked(HVTracked &&other) noexcept : val(other.val)  { ++live_count; }
    HVTracked &operator= (const HVTracked &) = default;
    HVTracked &operator= (HVTracked &&) noexcept = default;
    ~HVTracked()  { --live_count; }
};

// -------------------------------------

struct HVThrowOnCopy  {

    inline static int   live_count { 0 };
    inline static bool  should_throw { false };
    int                 val { 0 };

    explicit HVThrowOnCopy(int v = 0) : val(v)  { ++live_count; }
    HVThrowOnCopy(const HVThrowOnCopy &other) : val(other.val)  {
        if (should_throw)
            throw std::runtime_error("HVThrowOnCopy");
        ++live_count;
    }
    HVThrowOnCopy(HVThrowOnCopy &&other) noexcept : val(other.val)  {
        ++live_count;
    }
    HVThrowOnCopy &operator= (const HVThrowOnCopy &) = default;
    HVThrowOnCopy &operator= (HVThrowOnCopy &&) noexcept = default;
    ~HVThrowOnCopy()  { --live_count; }
};

// -------------------------------------

static void test_heterovector_exception_safety()  {

    std::cout << "\nTesting HeteroVector exception safety ..." << std::endl;

    HVTracked::live_count = 0;
    HVThrowOnCopy::live_count = 0;
    HVThrowOnCopy::should_throw = false;

    {
        HeteroVector<>  src;

        // Register > 2 distinct types to exercise function-table growth
        //
        src.push_back(HVTracked(1));
        src.push_back(HVTracked(2));
        src.push_back(100);
        src.push_back(3.14);
        src.push_back(std::string("hello"));
        src.push_back(HVThrowOnCopy(10));
        src.push_back(HVThrowOnCopy(20));

        assert(HVTracked::live_count == 2);
        assert(HVThrowOnCopy::live_count == 2);

        // Copy constructor throws midway: already-copied HVTracked entries
        // must be cleaned up instead of leaking in static vectors_<T>
        //
        HVThrowOnCopy::should_throw = true;
        bool    copy_ctor_threw { false };

        try  {
            HeteroVector<>  copy_hv(src);
            (void) copy_hv;
        }
        catch (const std::runtime_error &)  {
            copy_ctor_threw = true;
        }
        assert(copy_ctor_threw);
        (void) copy_ctor_threw;
        assert(HVTracked::live_count == 2);
        assert(HVThrowOnCopy::live_count == 2);

        // Copy assignment throws midway: target must clean up both prior and
        // partially-copied entries and remain reusable
        //
        HeteroVector<>  dst;

        dst.push_back(HVTracked(99));
        assert(HVTracked::live_count == 3);

        bool    copy_assign_threw { false };

        try  {
            dst = src;
        }
        catch (const std::runtime_error &)  {
            copy_assign_threw = true;
        }
        assert(copy_assign_threw);
        (void) copy_assign_threw;
        assert(HVTracked::live_count == 2);
        assert(HVThrowOnCopy::live_count == 2);
        assert(dst.empty<HVTracked>());
        assert(dst.empty<HVThrowOnCopy>());

        dst.push_back(HVTracked(42));
        assert(dst.size<HVTracked>() == 1);
        assert(dst.at<HVTracked>(0).val == 42);
        assert(HVTracked::live_count == 3);

        // Normal copy, move, and clear after exception recovery
        //
        HVThrowOnCopy::should_throw = false;

        HeteroVector<>  ok_copy(src);

        assert(ok_copy.size<HVTracked>() == 2);
        assert(ok_copy.size<HVThrowOnCopy>() == 2);
        assert(ok_copy.size<int>() == 1);
        assert(ok_copy.size<double>() == 1);
        assert(ok_copy.size<std::string>() == 1);

        HeteroVector<>  moved(std::move(ok_copy));

        assert(moved.size<HVTracked>() == 2);
        assert(moved.at<HVTracked>(1).val == 2);
        assert(moved.at<std::string>(0) == "hello");

        moved.clear();
        assert(moved.empty<HVTracked>());
    }

    assert(HVTracked::live_count == 0);
    assert(HVThrowOnCopy::live_count == 0);
}

// -----------------------------------------------------------------------------

int main(int, char *[])  {

    ULDataFrame::set_optimum_thread_level();

    test_permutation_vec();
    test_get_data_every_n();
    test_get_n_largest_data();
    test_get_n_smallest_data();
    test_is_nan_mask();
    test_is_infinity_mask();
    test_is_default_mask();
    test_SkewVisitor();
    test_KurtosisVisitor();
    test_ConfIntervalVisitor();
    test_CoeffVariationVisitor();
    test_gen_join();
    test_gen_join2();
    test_ChiSquaredTestVisitor();
    test_get_matrix();
    test_get_matrix_2();
    test_ARIMAVisitor();
    test_HWESForecastVisitor();
    test_LSTMForecastVisitor();
    test_kshape_groups();
    test_count();
    test_class_count();
    test_AnomalyDetectByKNNVisitor();
    test_BIRCHVisitor();
    test_get_data_by_birch();
    test_md_stats();
    test_KrigingVisitor();
    test_asof_join();
    test_crosstab();
    test_pivot_table();
    test_pivot_unpivot_stress();
    test_JarqueBeraTestVisitor();
    test_LjungBoxTestVisitor();
    test_DurbinWatsonVisitor();
    test_SilhouetteScoreVisitor();
    test_DaviesBouldinIndexVisitor();
    test_CalinskiHarabaszVisitor();
    test_AnomalyDetectByIsoForestVisitor();
    test_DivergenceVisitor();
    test_GradientVisitor();
    test_JacobianVisitor();
    test_LaplacianVisitor();
    test_remove_data_by_isof();
    test_read_chunked_data();
    test_streamed_write();
    test_StreamAppender();
    test_parallel_sort();
    test_StochasticOscillatorVisitor();
    test_MoneyFlowIndexVisitor();
    test_AroonVisitor();
    test_DonchianChannelsVisitor();
    test_SupertrendVisitor();
    test_IchimokuVisitor();
    test_ValueAtRiskVisitor();
    test_CalmarRatioVisitor();
    test_InformationRatioVisitor();
    test_EWMAVolVisitor();
    test_RogersSatchellVolVisitor();
    test_AmihudIlliquidityVisitor();
    test_CorwinSchultzSpreadVisitor();
    test_VolumeProfileVisitor();
    test_PairsSpreadVisitor();
    test_HalfLifeVisitor();
    test_join_2();
    test_pivot_unpivot_stress();
    test_empty_view();
    test_heterovector_exception_safety();

    return (0);
}

// ----------------------------------------------------------------------------

// Local Variables:
// mode:C++
// tab-width:4
// c-basic-offset:4
// End:
