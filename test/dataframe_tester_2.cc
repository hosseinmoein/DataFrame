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

#include <cassert>
#include <iostream>
#include <string>

using namespace hmdf;

// A DataFrame with ulong index type
//
using MyDataFrame = StdDataFrame64<unsigned long>;

template<typename T>
using StlVecType = typename MyDataFrame::template StlVecType<T>;

// -----------------------------------------------------------------------------

static void test_get_reindexed()  {

    std::cout << "\nTesting get_reindexed( ) ..." << std::endl;

    MyDataFrame df;

    StlVecType<unsigned long>  idxvec =
        { 1UL, 2UL, 3UL, 10UL, 5UL, 7UL, 8UL, 12UL, 9UL, 12UL, 10UL, 13UL,
          10UL, 15UL, 14UL };
    StlVecType<double>         dblvec =
        { 0.0, 15.0, 14.0, 2.0, 1.0, 12.0, 11.0, 8.0, 7.0, 6.0, 5.0, 4.0, 3.0,
          9.0, 10.0 };
    StlVecType<double>         dblvec2 =
        { 100.0, 101.0, 102.0, 103.0, 104.0, 105.0, 106.55, 107.34, 1.8, 111.0,
          112.0, 113.0, 114.0, 115.0, 116.0 };
    StlVecType<int>            intvec = { 1, 2, 3, 4, 5, 8, 6, 7, 11, 14, 9 };
    StlVecType<std::string>    strvec =
       { "zz", "bb", "cc", "ww", "ee", "ff", "gg", "hh", "ii", "jj", "kk",
         "ll", "mm", "nn", "oo" };

    df.load_data(std::move(idxvec),
                 std::make_pair("dbl_col", dblvec),
                 std::make_pair("dbl_col_2", dblvec2),
                 std::make_pair("str_col", strvec));
    df.load_column("int_col",
                   std::move(intvec),
                   nan_policy::dont_pad_with_nans);

    auto    result1 =
        df.get_reindexed<double, int, double, std::string>
            ("dbl_col", "OLD_IDX");

    assert(result1.get_index().size() == 15);
    assert(result1.get_column<double>("dbl_col_2").size() == 15);
    assert(result1.get_column<unsigned long>("OLD_IDX").size() == 15);
    assert(result1.get_column<std::string>("str_col").size() == 15);
    assert(result1.get_column<int>("int_col").size() == 11);
    assert(result1.get_index()[0] == 0);
    assert(result1.get_index()[14] == 10.0);
    assert(result1.get_column<int>("int_col")[3] == 4);
    assert(result1.get_column<int>("int_col")[9] == 14);
    assert(result1.get_column<std::string>("str_col")[5] == "ff");
    assert(result1.get_column<double>("dbl_col_2")[10] == 112.0);

    auto    result2 =
        df.get_reindexed<int, int, double, std::string>("int_col", "OLD_IDX");

    assert(result2.get_index().size() == 11);
    assert(result2.get_column<double>("dbl_col_2").size() == 11);
    assert(result2.get_column<double>("dbl_col").size() == 11);
    assert(result2.get_column<unsigned long>("OLD_IDX").size() == 11);
    assert(result2.get_column<std::string>("str_col").size() == 11);
    assert(result2.get_column<double>("dbl_col_2")[10] == 112.0);
    assert(result2.get_column<double>("dbl_col")[3] == 2.0);
    assert(result2.get_column<std::string>("str_col")[5] == "ff");
    assert(result2.get_index()[0] == 1);
    assert(result2.get_index()[10] == 9);
}

// -----------------------------------------------------------------------------

static void test_get_reindexed_view()  {

    std::cout << "\nTesting get_reindexed_view( ) ..." << std::endl;

    MyDataFrame df;

    StlVecType<unsigned long>  idxvec =
        { 1UL, 2UL, 3UL, 10UL, 5UL, 7UL, 8UL, 12UL, 9UL, 12UL, 10UL, 13UL,
          10UL, 15UL, 14UL };
    StlVecType<double>         dblvec =
        { 0.0, 15.0, 14.0, 2.0, 1.0, 12.0, 11.0, 8.0, 7.0, 6.0, 5.0, 4.0, 3.0,
          9.0, 10.0 };
    StlVecType<double>         dblvec2 =
        { 100.0, 101.0, 102.0, 103.0, 104.0, 105.0, 106.55, 107.34, 1.8, 111.0,
          112.0, 113.0, 114.0, 115.0, 116.0 };
    StlVecType<int>            intvec = { 1, 2, 3, 4, 5, 8, 6, 7, 11, 14, 9 };
    StlVecType<std::string>    strvec =
        { "zz", "bb", "cc", "ww", "ee", "ff", "gg", "hh", "ii", "jj", "kk",
          "ll", "mm", "nn", "oo" };

    df.load_data(std::move(idxvec),
                 std::make_pair("dbl_col", dblvec),
                 std::make_pair("dbl_col_2", dblvec2),
                 std::make_pair("str_col", strvec));
    df.load_column("int_col",
                   std::move(intvec),
                   nan_policy::dont_pad_with_nans);

    const MyDataFrame   &const_df = df;
    auto                result1 =
        df.get_reindexed_view<double, int, double, std::string>
            ("dbl_col", "OLD_IDX");
    auto                const_result1 =
        const_df.get_reindexed_view<double, int, double, std::string>
            ("dbl_col", "OLD_IDX");

    assert(result1.get_index().size() == 15);
    assert(result1.get_column<double>("dbl_col_2").size() == 15);
    assert(result1.get_column<unsigned long>("OLD_IDX").size() == 15);
    assert(result1.get_column<std::string>("str_col").size() == 15);
    assert(result1.get_column<int>("int_col").size() == 11);
    assert(result1.get_index()[0] == 0);
    assert(result1.get_index()[14] == 10.0);
    assert(result1.get_column<int>("int_col")[3] == 4);
    assert(result1.get_column<int>("int_col")[9] == 14);
    assert(result1.get_column<std::string>("str_col")[5] == "ff");
    assert(result1.get_column<double>("dbl_col_2")[10] == 112.0);

    assert(const_result1.get_index().size() == 15);
    assert(const_result1.get_column<double>("dbl_col_2").size() == 15);
    assert(const_result1.get_column<unsigned long>("OLD_IDX").size() == 15);
    assert(const_result1.get_column<std::string>("str_col").size() == 15);
    assert(const_result1.get_column<int>("int_col").size() == 11);
    assert(const_result1.get_index()[0] == 0);
    assert(const_result1.get_index()[14] == 10.0);
    assert(const_result1.get_column<int>("int_col")[3] == 4);
    assert(const_result1.get_column<int>("int_col")[9] == 14);
    assert(const_result1.get_column<std::string>("str_col")[5] == "ff");
    assert(const_result1.get_column<double>("dbl_col_2")[10] == 112.0);

    auto    result2 =
        df.get_reindexed_view<int, int, double, std::string>
            ("int_col", "OLD_IDX");
    auto    const_result2 =
        const_df.get_reindexed_view<int, int, double, std::string>
            ("int_col", "OLD_IDX");

    assert(result2.get_index().size() == 11);
    assert(result2.get_column<double>("dbl_col_2").size() == 11);
    assert(result2.get_column<double>("dbl_col").size() == 11);
    assert(result2.get_column<unsigned long>("OLD_IDX").size() == 11);
    assert(result2.get_column<std::string>("str_col").size() == 11);
    assert(result2.get_column<double>("dbl_col_2")[10] == 112.0);
    assert(result2.get_column<double>("dbl_col")[3] == 2.0);
    assert(result2.get_column<std::string>("str_col")[5] == "ff");
    assert(result2.get_index()[0] == 1);
    assert(result2.get_index()[10] == 9);

    assert(const_result2.get_index().size() == 11);
    assert(const_result2.get_column<double>("dbl_col_2").size() == 11);
    assert(const_result2.get_column<double>("dbl_col").size() == 11);
    assert(const_result2.get_column<unsigned long>("OLD_IDX").size() == 11);
    assert(const_result2.get_column<std::string>("str_col").size() == 11);
    assert(const_result2.get_column<double>("dbl_col_2")[10] == 112.0);
    assert(const_result2.get_column<double>("dbl_col")[3] == 2.0);
    assert(const_result2.get_column<std::string>("str_col")[5] == "ff");
    assert(const_result2.get_index()[0] == 1);
    assert(const_result2.get_index()[10] == 9);

    result2.get_column<double>("dbl_col")[3] = 1002.45;
    assert(result2.get_column<double>("dbl_col")[3] == 1002.45);
    assert(df.get_column<double>("dbl_col")[3] ==
           result2.get_column<double>("dbl_col")[3]);
}

// -----------------------------------------------------------------------------

static void test_retype_column()  {

    std::cout << "\nTesting retype_column( ) ..." << std::endl;

    StlVecType<unsigned long>  idxvec =
        { 1UL, 2UL, 3UL, 10UL, 5UL, 7UL, 8UL, 12UL, 9UL, 12UL,
          10UL, 13UL, 10UL, 15UL, 14UL };
    StlVecType<int>            intvec =
        { -1, 2, 3, 4, 5, 8, -6, 7, 11, 14, -9, 12, 13, 14, 15 };
    StlVecType<std::string>    strvec =
        { "11", "22", "33", "44", "55", "66", "-77", "88", "99", "100",
          "101", "102", "103", "104", "-105" };
    MyDataFrame                df;

    df.load_data(std::move(idxvec),
                 std::make_pair("str_col", strvec),
                 std::make_pair("int_col", intvec));

    df.retype_column<int, long>("int_col",
                                [](const int &val) -> long {
                                    return (long(val));
                                });
    assert(df.get_index().size() == 15);
    assert(df.get_column<long>("int_col").size() == 15);
    assert(df.get_column<long>("int_col")[0] == -1L);
    assert(df.get_column<long>("int_col")[1] == 2L);
    assert(df.get_column<long>("int_col")[6] == -6L);
    assert(df.get_column<long>("int_col")[8] == 11L);
    assert(df.get_column<std::string>("str_col")[0] == "11");
    assert(df.get_column<std::string>("str_col")[6] == "-77");

    df.retype_column<std::string, int>("str_col",
                                       [](const std::string &val) -> int {
                                           return (std::stoi(val));
                                       });
    assert(df.get_index().size() == 15);
    assert(df.get_column<long>("int_col").size() == 15);
    assert(df.get_column<int>("str_col").size() == 15);
    assert(df.get_column<long>("int_col")[6] == -6L);
    assert(df.get_column<long>("int_col")[8] == 11L);
    assert(df.get_column<int>("str_col")[0] == 11);
    assert(df.get_column<int>("str_col")[6] == -77);
}

// -----------------------------------------------------------------------------

static void test_load_align_column()  {

    std::cout << "\nTesting load_align_column( ) ..." << std::endl;

    StlVecType<unsigned long>  idxvec =
        { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
          16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28 };
    StlVecType<int>            intvec =
        { -1, 2, 3, 4, 5, 8, -6, 7, 11, 14, -9, 12, 13, 14, 15 };
    StlVecType<double>         summary_vec = { 100, 200, 300, 400, 500 };

    MyDataFrame df;

    df.load_data(std::move(idxvec), std::make_pair("int_col", intvec));
    df.load_align_column("summary_col",
                         std::move(summary_vec),
                         5,
                         true,
                         std::numeric_limits<double>::quiet_NaN());

    StlVecType<double> summary_vec_2 = { 102, 202, 302, 402, 502 };

    df.load_align_column("summary_col_2",
                         std::move(summary_vec_2),
                         5,
                         false,
                         std::numeric_limits<double>::quiet_NaN());

    assert(df.get_column<double>("summary_col").size() == 28);
    assert(df.get_column<double>("summary_col_2").size() == 28);
    assert(df.get_column<double>("summary_col")[0] == 100);
    assert(std::isnan(df.get_column<double>("summary_col_2")[0]));
    assert(df.get_column<double>("summary_col")[5] == 200);
    assert(std::isnan(df.get_column<double>("summary_col")[6]));
    assert(df.get_column<double>("summary_col_2")[5] == 102);
    assert(df.get_column<double>("summary_col")[20] == 500);
    assert(df.get_column<double>("summary_col_2")[25] == 502);
    assert(std::isnan(df.get_column<double>("summary_col")[27]));
    assert(std::isnan(df.get_column<double>("summary_col")[26]));
    assert(std::isnan(df.get_column<double>("summary_col_2")[27]));
    assert(std::isnan(df.get_column<double>("summary_col_2")[26]));
}

// -----------------------------------------------------------------------------

static void test_get_columns_info()  {

    std::cout << "\nTesting get_columns_info( ) ..." << std::endl;

    MyDataFrame df;

    StlVecType<unsigned long>  idxvec =
        { 1UL, 2UL, 3UL, 10UL, 5UL, 7UL, 8UL, 12UL, 9UL, 12UL, 10UL, 13UL,
          10UL, 15UL, 14UL };
    StlVecType<double>         dblvec =
        { 0.0, 15.0, 14.0, 2.0, 1.0, 12.0, 11.0, 8.0, 7.0, 6.0, 5.0, 4.0, 3.0,
          9.0, 10.0 };
    StlVecType<double>         dblvec2 =
        { 100.0, 101.0, 102.0, 103.0, 104.0, 105.0, 106.55, 107.34, 1.8, 111.0,
          112.0, 113.0, 114.0, 115.0, 116.0 };
    StlVecType<int>            intvec = { 1, 2, 3, 4, 5, 8, 6, 7, 11, 14, 9 };
    StlVecType<std::string>    strvec =
        { "zz", "bb", "cc", "ww", "ee", "ff", "gg", "hh", "ii", "jj", "kk",
          "ll", "mm", "nn", "oo" };

    df.load_data(std::move(idxvec),
                 std::make_pair("dbl_col", dblvec),
                 std::make_pair("dbl_col_2", dblvec2),
                 std::make_pair("str_col", strvec));
    df.load_column("int_col",
                   std::move(intvec),
                   nan_policy::dont_pad_with_nans);

    auto    result = df.get_columns_info<int, double, std::string>();
    bool    dbl_col_found = false;
    bool    dbl_col_2_found = false;
    bool    str_col_found = false;
    bool    int_col_found = false;

    for (auto citer: result)  {
        if (std::get<0>(citer) == "dbl_col")  {
            dbl_col_found = true;
            assert(std::get<1>(citer) == 15);
            assert(std::get<2>(citer) == std::type_index(typeid(double)));
        }
        if (std::get<0>(citer) == "dbl_col_2")  {
            dbl_col_2_found = true;
            assert(std::get<1>(citer) == 15);
            assert(std::get<2>(citer) == std::type_index(typeid(double)));
        }
        if (std::get<0>(citer) == "str_col")  {
            str_col_found = true;
            assert(std::get<1>(citer) == 15);
            assert(std::get<2>(citer) == std::type_index(typeid(std::string)));
        }
        if (std::get<0>(citer) == "int_col")  {
            int_col_found = true;
            assert(std::get<1>(citer) == 11);
            assert(std::get<2>(citer) == std::type_index(typeid(int)));
        }
    }
    assert(dbl_col_found);
    assert(dbl_col_2_found);
    assert(str_col_found);
    assert(int_col_found);
}

// -----------------------------------------------------------------------------

static void test_CategoryVisitor()  {

    std::cout << "\nTesting CategoryVisitor{ } ..." << std::endl;

    MyDataFrame df;

    StlVecType<unsigned long>  idxvec =
        { 1UL, 2UL, 3UL, 10UL, 5UL, 7UL, 8UL, 12UL, 9UL, 12UL, 10UL, 13UL,
          10UL, 15UL, 14UL };
    StlVecType<double>         dblvec =
        { 0.0, 15.0, 14.0, 15.0, 1.0, 12.0, 11.0, 8.0, 15.0, 6.0,
          std::numeric_limits<double>::quiet_NaN(),
          4.0, 14.0, 14.0, 20.0 };
    StlVecType<int>            intvec = { 1, 2, 3, 4, 5, 8, 6, 7, 11, 14, 9 };
    StlVecType<std::string>    strvec =
        { "zz", "bb", "zz", "ww", "ee", "ff", "gg", "zz", "ii", "jj", "kk",
          "ll", "mm", "ee", "" };

    df.load_data(std::move(idxvec),
                 std::make_pair("dbl_col", dblvec),
                 std::make_pair("str_col", strvec));
    df.load_column("int_col",
                   std::move(intvec),
                   nan_policy::dont_pad_with_nans);

    CategoryVisitor<double, unsigned long, 64> cat;
    auto                    result =
        df.single_act_visit<double>("dbl_col", cat).get_result();

    assert(result.size() == 15);
    assert(result[0] == 0);
    assert(result[1] == 1);
    assert(result[2] == 2);
    assert(result[3] == 1);
    assert(result[4] == 3);
    assert(result[8] == 1);
    assert(result[13] == 2);
    assert(result[12] == 2);
    assert(result[11] == 8);
    assert(result[10] == static_cast<unsigned long>(-1));

    CategoryVisitor<std::string, unsigned long, 64>    cat2;
    auto                            result2 =
        df.single_act_visit<std::string>("str_col", cat2).get_result();

    assert(result2.size() == 15);
    assert(result2[0] == 0);
    assert(result2[1] == 1);
    assert(result2[2] == 0);
    assert(result2[13] == 3);
}

// -----------------------------------------------------------------------------

static void test_FactorizeVisitor()  {

    std::cout << "\nTesting FactorizeVisitor{ } ..." << std::endl;

    MyDataFrame df;

    StlVecType<unsigned long>  idxvec =
        { 1UL, 2UL, 3UL, 10UL, 5UL, 7UL, 8UL, 12UL, 9UL, 12UL, 10UL, 13UL,
          10UL, 15UL, 14UL };
    StlVecType<double>         dblvec =
        { 0.0, 15.0, 14.0, 2.0, 1.0, 12.0, 11.0, 8.0, 7.0, 6.0, 5.0, 4.0, 3.0,
          9.0, 10.0 };
    StlVecType<double>         dblvec2 =
        { 100.0, 101.0, 102.0, 103.0, 104.0, 105.0, 106.55, 107.34, 1.8, 111.0,
          112.0, 113.0, 114.0, 115.0, 116.0 };
    StlVecType<int>            intvec = { 1, 2, 3, 4, 5, 8, 6, 7, 11, 14, 9 };
    StlVecType<std::string>    strvec =
        { "zz", "bb", "cc", "ww", "ee", "ff", "gg", "hh", "ii", "jj", "kk",
          "ll", "mm", "nn", "oo" };

    df.load_data(std::move(idxvec),
                 std::make_pair("dbl_col", dblvec),
                 std::make_pair("dbl_col_2", dblvec2),
                 std::make_pair("str_col", strvec));
    df.load_column("int_col",
                   std::move(intvec),
                   nan_policy::dont_pad_with_nans);

    FactorizeVisitor<double, unsigned long, 64>
        fact([] (const double &f) -> char {
            return (char(f > 106.0 && f < 114.0));
        });

    df.load_column("bool_col",
                   df.single_act_visit<double>("dbl_col_2", fact).get_result());
    assert(df.get_column<char>("bool_col").size() == 15);
    assert(df.get_column<char>("bool_col")[0] == false);
    assert(df.get_column<char>("bool_col")[4] == false);
    assert(df.get_column<char>("bool_col")[6] == true);
    assert(df.get_column<char>("bool_col")[7] == true);
    assert(df.get_column<char>("bool_col")[8] == false);
    assert(df.get_column<char>("bool_col")[9] == true);
    assert(df.get_column<char>("bool_col")[11] == true);
    assert(df.get_column<char>("bool_col")[13] == false);
}

// -----------------------------------------------------------------------------

static void test_pattern_match()  {

    std::cout << "\nTesting pattern_match( ) ..." << std::endl;

    const size_t            item_cnt = 8192;
    MyDataFrame             df;
    RandGenParams<double>   p;

    p.mean = 5.6;
    p.std = 0.5;
    p.seed = 123;
    p.min_value = 0;
    p.max_value = 30;

    df.load_data(MyDataFrame::gen_sequence_index(0, item_cnt, 1),
                 std::make_pair(
                     "lognormal",
                     gen_lognormal_dist<double, 64>(item_cnt, p)),
                 std::make_pair(
                     "normal",
                     gen_normal_dist<double, 64>(item_cnt, p)),
                 std::make_pair(
                     "uniform_real",
                     gen_uniform_real_dist<double, 64>(item_cnt, p)));
    p.mean = 0;
    p.std = 1.0;
    p.min_value = -30;
    p.max_value = 30;
    df.load_column("std_normal", gen_normal_dist<double, 64>(item_cnt, p));
    df.load_column<unsigned long>(
        "increasing",
        MyDataFrame::gen_sequence_index(0, item_cnt, 1));

    bool    result =
        df.pattern_match<double>("lognormal",
                                 pattern_spec::normally_distributed,
                                 0.01);
    assert(result == false);

    result = df.pattern_match<double>("normal",
                                     pattern_spec::normally_distributed,
                                     0.01);
    assert(result == true);

    result = df.pattern_match<double>(
                 "std_normal",
                 pattern_spec::standard_normally_distributed,
                 0.05);
    assert(result == true);

    result = df.pattern_match<double>("lognormal",
                                      pattern_spec::lognormally_distributed,
                                      0.01);
    assert(result == true);

    result = df.pattern_match<double>("normal",
                                      pattern_spec::lognormally_distributed,
                                      0.01);
    assert(result == false);

    result = df.pattern_match<double>("uniform_real",
                                      pattern_spec::lognormally_distributed,
                                      1.0);
    assert(result == false);

    result = df.pattern_match<double>("uniform_real",
                                      pattern_spec::normally_distributed,
                                      0.05);
    assert(result == false);

    result = df.pattern_match<unsigned long>(
                 "increasing",
                 pattern_spec::monotonic_increasing);
    assert(result == true);
    result = df.pattern_match<unsigned long>(
                 "increasing",
                 pattern_spec::strictly_monotonic_increasing);
    assert(result == true);

    df.get_column<unsigned long>("increasing")[10] = 9;

    result = df.pattern_match<unsigned long>(
                 "increasing",
                 pattern_spec::monotonic_increasing);
    assert(result == true);
    result = df.pattern_match<unsigned long>(
                 "increasing",
                 pattern_spec::strictly_monotonic_increasing);
    assert(result == false);

    df.get_column<unsigned long>("increasing")[1000] = 988;

    result = df.pattern_match<unsigned long>(
                 "increasing",
                 pattern_spec::monotonic_increasing);
    assert(result == false);
    result = df.pattern_match<unsigned long>(
                 "increasing",
                 pattern_spec::strictly_monotonic_increasing);
    assert(result == false);

    result = df.pattern_match<unsigned long>(
                 "increasing",
                 pattern_spec::monotonic_decreasing);
    assert(result == false);

    // Decreasing patterns, a single tie or break late in a long column
    //
    StlVecType<double>  down(item_cnt);

    for (size_t i = 0; i < item_cnt; ++i)
        down[i] = double(item_cnt - i);
    df.load_column("decreasing", std::move(down));

    result = df.pattern_match<double>(
                 "decreasing", pattern_spec::strictly_monotonic_decreasing);
    assert(result == true);
    result = df.pattern_match<double>(
                 "decreasing", pattern_spec::monotonic_increasing);
    assert(result == false);

    auto    &dec_col = df.get_column<double>("decreasing");

    dec_col[item_cnt - 1] = dec_col[item_cnt - 2];
    result = df.pattern_match<double>(
                 "decreasing", pattern_spec::monotonic_decreasing);
    assert(result == true);
    result = df.pattern_match<double>(
                 "decreasing", pattern_spec::strictly_monotonic_decreasing);
    assert(result == false);
    dec_col[item_cnt - 1] = 100.0;
    result = df.pattern_match<double>(
                 "decreasing", pattern_spec::monotonic_decreasing);
    assert(result == false);

    // Perfectly normal data must pass even a tight epsilon. An integer column
    // with the same shape must pass too.
    //
    StlVecType<double>  quantiles(item_cnt);
    StlVecType<int>     int_quantiles(item_cnt);
    StlVecType<double>  log_quantiles(item_cnt);

    for (size_t i = 0; i < item_cnt; ++i)  {
        const double    target = (double(i) + 0.5) / double(item_cnt);
        double          low = -10.0;
        double          high = 10.0;

        for (int k = 0; k < 60; ++k)  {
            const double    mid = (low + high) / 2.0;

            if (0.5 * std::erfc(-mid / std::sqrt(2.0)) < target)  low = mid;
            else  high = mid;
        }
        quantiles[i] = low;
        int_quantiles[i] = int(std::lround(100.0 + 15.0 * low));
        log_quantiles[i] = std::exp(0.1 * low);
    }
    df.load_column("quantiles", std::move(quantiles));
    df.load_column("int_quantiles", std::move(int_quantiles));
    df.load_column("log_quantiles", std::move(log_quantiles));

    result = df.pattern_match<double>(
                 "quantiles",
                 pattern_spec::standard_normally_distributed,
                 0.001);
    assert(result == true);
    result = df.pattern_match<int>("int_quantiles",
                                   pattern_spec::normally_distributed,
                                   0.03);
    assert(result == true);

    // Lognormal with a small sigma, and data with non-positive values
    //
    result = df.pattern_match<double>("log_quantiles",
                                      pattern_spec::lognormally_distributed,
                                      0.01);
    assert(result == true);
    result = df.pattern_match<double>("quantiles",
                                      pattern_spec::lognormally_distributed,
                                      1.0);
    assert(result == false);
}

// -----------------------------------------------------------------------------

static void test_ClipVisitor()  {

    std::cout << "\nTesting ClipVisitor{ } ..." << std::endl;

    MyDataFrame df;

    StlVecType<unsigned long>  idxvec =
        { 1UL, 2UL, 3UL, 10UL, 5UL, 7UL, 8UL, 12UL, 9UL, 12UL, 10UL, 13UL,
          10UL, 15UL, 14UL };
    StlVecType<double>         dblvec =
        { 0.0, 15.0, 14.0, 15.0, 1.0, 12.0, 11.0, 8.0, 15.0, 6.0,
          std::numeric_limits<double>::quiet_NaN(),
          4.0, 14.0, 14.0, 20.0 };
    StlVecType<int>            intvec = { 1, 2, 3, 4, 5, 8, 6, 7, 11, 14, 9 };
    StlVecType<std::string>    strvec =
        { "zz", "bb", "zz", "ww", "ee", "ff", "gg", "zz", "ii", "jj", "kk",
          "ll", "mm", "ee", "" };

    df.load_data(std::move(idxvec),
                 std::make_pair("dbl_col", dblvec),
                 std::make_pair("str_col", strvec));
    df.load_column("int_col",
                   std::move(intvec),
                   nan_policy::dont_pad_with_nans);

    const double        upper { 14 };
    const double        lower { 5 };
    ClipVisitor<double> clip { upper, lower };
    auto                result {
        df.visit<double>("dbl_col", clip).get_result()
    };

    assert(result == 7);
    assert(df.get_column<double>("dbl_col")[0] == 5.0);
    assert(df.get_column<double>("dbl_col")[1] == 14.0);
    assert(df.get_column<double>("dbl_col")[2] == 14.0);
    assert(df.get_column<double>("dbl_col")[4] == 5.0);
    assert(df.get_column<double>("dbl_col")[5] == 12.0);

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    StlVecType<ary_col_t>   ary_md  {
        { 1.0, 2.0, 3.0 }, { 10.0, 3.0, 0.2 }, { 3.0, 1.0, 4.0 },
        { 4.0, 2.5, 2.0 }, { 0.18, 12.0, 1.0 }, { 5.0, 1.5, 3.5 },
        { 2.5, 3.5, 2.5 }, { 3.5, 2.0, 1.0 }, { 1.0, 40.0, 4.5 },
        { 0.2, 3.0, 2.0 },
    };
    StlVecType<vec_col_t>   vec_md  {
        { 1.0, 2.0, 3.0 }, { 10.0, 3.0, 0.2 }, { 3.0, 1.0, 4.0 },
        { 4.0, 2.5, 2.0 }, { 0.18, 12.0, 1.0 }, { 5.0, 1.5, 3.5 },
        { 2.5, 3.5, 2.5 }, { 3.5, 2.0, 1.0 }, { 1.0, 40.0, 4.5 },
        { 0.2, 3.0, 2.0 },
    };

    df.load_column<ary_col_t>("ARY MD", std::move(ary_md),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC MD", std::move(vec_md),
                              nan_policy::dont_pad_with_nans);

    const vec_col_t         vec_upper = { 9.9, 10.0, 3.0 };
    const vec_col_t         vec_lower = { 0.8, 0.5, 0.99 };
    const ary_col_t         ary_upper = { 9.9, 10.0, 3.0 };
    const ary_col_t         ary_lower = { 0.8, 0.5, 0.99 };
    ClipVisitor<vec_col_t>  vec_clip {vec_upper, vec_lower};
    ClipVisitor<ary_col_t>  ary_clip {ary_upper, ary_lower};

    df.single_act_visit<vec_col_t>("VEC MD", vec_clip);
    df.visit<ary_col_t>("ARY MD", ary_clip);

    const auto  &vec_md_ref { df.get_column<vec_col_t>("VEC MD") };
    const auto  &ary_md_ref { df.get_column<ary_col_t>("ARY MD") };

    assert(vec_clip.get_result() == 9);
    assert(ary_clip.get_result() == 9);
    assert(vec_md_ref.size() == 10);
    assert(ary_md_ref.size() == 10);

    assert(vec_md_ref[0][0] == 1.0);
    assert(vec_md_ref[0][1] == 2.0);
    assert(vec_md_ref[0][2] == 3.0);
    assert(vec_md_ref[1][0] == 9.9);
    assert(vec_md_ref[1][1] == 3.0);
    assert(vec_md_ref[1][2] == 0.99);
    assert(vec_md_ref[4][0] == 0.8);
    assert(vec_md_ref[4][1] == 10.0);
    assert(vec_md_ref[4][2] == 1.0);
    assert(vec_md_ref[9][0] == 0.8);
    assert(vec_md_ref[9][1] == 3.0);
    assert(vec_md_ref[9][2] == 2.0);
    assert(ary_md_ref[0][0] == 1.0);
    assert(ary_md_ref[0][1] == 2.0);
    assert(ary_md_ref[0][2] == 3.0);
    assert(ary_md_ref[1][0] == 9.9);
    assert(ary_md_ref[1][1] == 3.0);
    assert(ary_md_ref[1][2] == 0.99);
    assert(ary_md_ref[4][0] == 0.8);
    assert(ary_md_ref[4][1] == 10.0);
    assert(ary_md_ref[4][2] == 1.0);
    assert(ary_md_ref[9][0] == 0.8);
    assert(ary_md_ref[9][1] == 3.0);
    assert(ary_md_ref[9][2] == 2.0);
}

// -----------------------------------------------------------------------------

static void test_SharpeRatioVisitor()  {

    std::cout << "\nTesting SharpeRatioVisitor{  } ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473 };
    StlVecType<double>         d1 =
        { 2.5, 2.45, -0.65, -0.1, -1.1, 1.87, 0.98, 0.34, 1.56, -0.34, 2.3,
          -0.34, -1.9, 0.387, 0.123, 1.06, -0.65, 2.03, 0.4, -1.0, 0.59 };
    StlVecType<double>         d2 =
        { 0.2, 0.58, -0.60, -0.08, 0.05, 0.87, 0.2, 0.4, 0.5, 0.06, 0.3, -0.34,
          -0.9, 0.8, -0.4, 0.86, 0.01, 1.02, -0.02, -1.5, 0.2 };
    StlVecType<int>            i1 = { 22, 23, 24, 25, 99 };
    MyDataFrame                 df;

    df.load_data(std::move(idx),
                 std::make_pair("asset", d1),
                 std::make_pair("benchmark", d2),
                 std::make_pair("col_3", i1));

    SharpeRatioVisitor<double>  sharpe_ratio;
    const auto                  result =
        df.single_act_visit<double, double>("asset", "benchmark",
                                            sharpe_ratio, true).get_result();

    assert(fabs(result - 0.425631) < 0.00001);

    SharpeRatioVisitor<double>  sortino_ratio { false, true };
    const auto                  result2 =
        df.single_act_visit<double, double>("asset", "benchmark",
                                            sortino_ratio, true).get_result();

    assert(fabs(result2 - 1.0295) < 0.0001);
}

// -----------------------------------------------------------------------------

static void test_RankVisitor()  {

    std::cout << "\nTesting RankVisitor{  } ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473 };
    StlVecType<double>         d1 =
        { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19,
          20, 21 };
    StlVecType<double>         d2 =
        { 10, 2, 3, 4, 5, 13, 7, 8, 9, 10, 1, 12, 13, 10, 15, 16, 17, 18, 19,
          20, 13 };
    StlVecType<int>            i1 = { 22, 23, 24, 25, 99 };
    MyDataFrame                 df;

    df.load_data(std::move(idx),
                 std::make_pair("d1_col", d1),
                 std::make_pair("d2_col", d2),
                 std::make_pair("col_3", i1));

    RankVisitor<double, unsigned long, 64> avg_rank_v(rank_policy::average);
    RankVisitor<double, unsigned long, 64> first_rank_v(rank_policy::first);
    RankVisitor<double, unsigned long, 64> last_rank_v(rank_policy::last);
    RankVisitor<double, unsigned long, 64> actual_rank_v(rank_policy::actual);
    const auto          actual_result =
        df.single_act_visit<double>("d1_col", actual_rank_v).get_result();
    const auto          avg_result =
        df.single_act_visit<double>("d1_col", avg_rank_v).get_result();
    const auto          first_result =
        df.single_act_visit<double>("d1_col", first_rank_v).get_result();
    const auto          last_result =
        df.single_act_visit<double>("d1_col", last_rank_v).get_result();

    for (size_t i = 0; i < actual_result.size(); ++i)
        assert(actual_result[i] == double(i));
    assert(actual_result == avg_result);
    assert(actual_result == last_result);
    assert(actual_result == first_result);

    const auto  actual_result2 =
        df.single_act_visit<double>("d2_col", actual_rank_v).get_result();
    const auto  avg_result2 =
        df.single_act_visit<double>("d2_col", avg_rank_v).get_result();
    const auto  first_result2 =
        df.single_act_visit<double>("d2_col", first_rank_v).get_result();
    const auto  last_result2 =
        df.single_act_visit<double>("d2_col", last_rank_v).get_result();

    StlVecType<double> ar_equal { 8, 1, 2, 3, 4, 12, 5, 6, 7, 9, 0, 11, 13,
                                   10, 15, 16, 17, 18, 19, 20, 14 };

    assert(actual_result2 == ar_equal);
    ar_equal = StlVecType<double> { 9, 1, 2, 3, 4, 13, 5, 6, 7, 9, 0, 11, 13,
                                     9, 15, 16, 17, 18, 19, 20, 13 };
    assert(avg_result2 == ar_equal);
    ar_equal = StlVecType<double> { 8, 1, 2, 3, 4, 12, 5, 6, 7, 8, 0, 11, 12,
                                     8, 15, 16, 17, 18, 19, 20, 12 };
    assert(first_result2 == ar_equal);
    ar_equal = StlVecType<double> { 10, 1, 2, 3, 4, 14, 5, 6, 7, 10, 0, 11, 14,
                                     10, 15, 16, 17, 18, 19, 20, 14 };
    assert(last_result2 == ar_equal);
}

// -----------------------------------------------------------------------------

static void test_SigmoidVisitor()  {

    std::cout << "\nTesting SigmoidVisitor{  } ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473 };
    StlVecType<double>         d1 =
        { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19,
          20, 21 };
    StlVecType<double>         d2 =
        { 0.23, 0.25, 0.256, 0.26, 0.268, 0.271, 0.279, 0.285, 0.29, 0.3, 0.5,
          -0.2, 1, 0, 2, 0, -0.1, 0.55, 0.58, 0.6, 0.7 };
    StlVecType<int>            i1 = { 22, 23, 24, 25, 99 };
    MyDataFrame                 df;

    df.load_data(std::move(idx),
                 std::make_pair("d1_col", d1),
                 std::make_pair("d2_col", d2),
                 std::make_pair("col_3", i1));

    SigmoidVisitor<double, unsigned long, 64>  sig_log(sigmoid_type::logistic);
    SigmoidVisitor<double, unsigned long, 64>  sig_alg(sigmoid_type::algebraic);
    SigmoidVisitor<double, unsigned long, 64>  sig_tan(
        sigmoid_type::hyperbolic_tan);
    SigmoidVisitor<double, unsigned long, 64>  sig_atan(
        sigmoid_type::arc_tan);
    SigmoidVisitor<double, unsigned long, 64>  sig_err(
        sigmoid_type::error_function);
    SigmoidVisitor<double, unsigned long, 64>  sig_gud(
        sigmoid_type::gudermannian);
    SigmoidVisitor<double, unsigned long, 64>  sig_smo(
        sigmoid_type::smoothstep);
    const auto              log_result =
        df.single_act_visit<double>("d1_col", sig_log).get_result();
    const auto              alg_result =
        df.single_act_visit<double>("d1_col", sig_alg).get_result();
    const auto              tan_result =
        df.single_act_visit<double>("d1_col", sig_tan).get_result();
    const auto              atan_result =
        df.single_act_visit<double>("d1_col", sig_atan).get_result();
    const auto              err_result =
        df.single_act_visit<double>("d1_col", sig_err).get_result();
    const auto              gud_result =
        df.single_act_visit<double>("d1_col", sig_gud).get_result();
    const auto              smo_result =
        df.single_act_visit<double>("d2_col", sig_smo).get_result();

    StlVecType<double> result {
        0.731059, 0.880797, 0.952574, 0.982014, 0.993307, 0.997527, 0.999089,
        0.999665, 0.999877, 0.999955, 0.999983, 0.999994, 0.999998, 0.999999,
        1, 1, 1, 1, 1, 1, 1 };

    for (size_t i = 0; i < result.size(); ++i)
        assert(fabs(result[i] - log_result[i]) < 0.00001);

    result = StlVecType<double> {
        0.707107, 0.894427, 0.948683, 0.970143, 0.980581, 0.986394, 0.989949,
        0.992278, 0.993884, 0.995037, 0.995893, 0.996546, 0.997054, 0.997459,
        0.997785, 0.998053, 0.998274, 0.99846, 0.998618, 0.998752, 0.998868 };
    for (size_t i = 0; i < result.size(); ++i)
        assert(fabs(result[i] - alg_result[i]) < 0.00001);

    result = StlVecType<double> {
        0.761594, 0.964028, 0.995055, 0.999329, 0.999909, 0.999988, 0.999998,
        1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1 };
    for (size_t i = 0; i < result.size(); ++i)
        assert(fabs(result[i] - tan_result[i]) < 0.00001);

    result = StlVecType<double> {
        0.785398, 1.10715, 1.24905, 1.32582, 1.3734, 1.40565, 1.4289, 1.44644,
        1.46014, 1.47113, 1.48014, 1.48766, 1.49402, 1.49949, 1.50423, 1.50838,
        1.51204, 1.5153, 1.51821, 1.52084, 1.52321 };
    for (size_t i = 0; i < result.size(); ++i)
        assert(fabs(result[i] - atan_result[i]) < 0.00001);

    result = StlVecType<double> {
        0.842701, 0.995322, 0.999978, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
        1, 1, 1, 1 };
    for (size_t i = 0; i < result.size(); ++i)
       assert(fabs(result[i] - err_result[i]) < 0.00001);

    result = StlVecType<double> {
        0.865769, 1.30176, 1.4713, 1.53417, 1.55732, 1.56584, 1.56897, 1.57013,
        1.57055, 1.57071, 1.57076, 1.57078, 1.57079, 1.57079, 1.5708, 1.5708,
        1.5708, 1.5708, 1.5708, 1.5708, 1.5708 };
    for (size_t i = 0; i < result.size(); ++i)
       assert(fabs(result[i] - gud_result[i]) < 0.00001);

    result = StlVecType<double> {
        0.134366, 0.15625, 0.163054, 0.167648, 0.176974, 0.180518, 0.190088,
        0.197377, 0.203522, 0.216, 0.5, 0, 1, 0, 1, 0, 0, 0.57475, 0.618976,
        0.648, 0.784 };
    for (size_t i = 0; i < result.size(); ++i)
       assert(fabs(result[i] - smo_result[i]) < 0.00001);

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    StlVecType<ary_col_t>   ary_md  {
        { 1.0, 2.0, 3.0 }, { 2.0, 3.0, 1.5 }, { 3.0, 1.0, 4.0 },
        { 4.0, 2.5, 2.0 }, { 1.5, 4.0, 1.0 }, { 5.0, 1.5, 3.5 },
        { 2.5, 3.5, 2.5 }, { 3.5, 2.0, 1.0 }, { 1.0, 5.0, 4.5 },
        { 4.5, 3.0, 2.0 },
    };
    StlVecType<vec_col_t>   vec_md  {
        { 1.0, 2.0, 3.0 }, { 2.0, 3.0, 1.5 }, { 3.0, 1.0, 4.0 },
        { 4.0, 2.5, 2.0 }, { 1.5, 4.0, 1.0 }, { 5.0, 1.5, 3.5 },
        { 2.5, 3.5, 2.5 }, { 3.5, 2.0, 1.0 }, { 1.0, 5.0, 4.5 },
        { 4.5, 3.0, 2.0 },
    };

    df.load_column<ary_col_t>("ARY MD", std::move(ary_md),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC MD", std::move(vec_md),
                              nan_policy::dont_pad_with_nans);

    SigmoidVisitor<ary_col_t, unsigned long, 64>  md_log_v {
        sigmoid_type::logistic
    };
    const auto                                    &md_log_res =
        df.single_act_visit<ary_col_t>("ARY MD", md_log_v).get_result();

    assert(md_log_res.size() == 10);
    for (const auto &ary : md_log_res)
        assert(ary.size() == dim);
    assert(std::fabs(md_log_res[0][0] - 0.731059) < 0.000001);
    assert(std::fabs(md_log_res[5][1] - 0.817574) < 0.000001);
    assert(std::fabs(md_log_res[9][2] - 0.880797) < 0.000001);

    SigmoidVisitor<vec_col_t, unsigned long, 64>  md_lgb_v {
        sigmoid_type::algebraic
    };
    const auto                                    &md_lgb_res =
        df.single_act_visit<vec_col_t>("VEC MD", md_lgb_v).get_result();

    assert(md_lgb_res.size() == 10);
    for (const auto &vec : md_lgb_res)
        assert(vec.size() == dim);
    assert(std::fabs(md_lgb_res[0][0] - 0.707107) < 0.000001);
    assert(std::fabs(md_lgb_res[5][1] - 0.83205) < 0.00001);
    assert(std::fabs(md_lgb_res[9][2] - 0.894427) < 0.000001);

    SigmoidVisitor<ary_col_t, unsigned long, 64>  md_gud_v {
        sigmoid_type::gudermannian
    };
    const auto                                    &md_gud_res =
        df.single_act_visit<ary_col_t>("ARY MD", md_gud_v).get_result();

    assert(md_gud_res.size() == 10);
    for (const auto &ary : md_gud_res)
        assert(ary.size() == dim);
    assert(std::fabs(md_gud_res[0][0] - 0.865769) < 0.000001);
    assert(std::fabs(md_gud_res[5][1] - 1.13173) < 0.00001);
    assert(std::fabs(md_gud_res[9][2] - 1.30176) < 0.00001);

}

// -----------------------------------------------------------------------------

static double my_max(const double &d1, const double &d2, const double &d3)  {

    return (std::max<double>({ d1, d2, d3 }));
}

static void test_combine()  {

    std::cout << "\nTesting combine( ) ..." << std::endl;

    StlVecType<unsigned long>   idx1 =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473 };
    StlVecType<unsigned long>   idx2 =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473 };
    StlVecType<unsigned long>   idx3 =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473 };
    StlVecType<double>          d1 =
        { 1, 2, 100, 4, 5, 6, 7, 8, 9, 10, 11, 300, 13, 14, 15, 16, 17, 18, 19,
          20, 200 };
    StlVecType<double>          d2 =
        { 1, 2, 1000, 4, 5, 6, 7, 8, 9, 10, 11, 3000, 13, 14, 15, 16, 17, 18,
          19, 20, 2000 };
    StlVecType<double>          d3 =
        { 1, 2, 5000, 4, 5, 6, 7, 8, 9, 10, 11, 7000, 13, 14, 15, 16, 17, 18,
          19, 20, 8000 };
    MyDataFrame                 df1;
    MyDataFrame                 df2;
    MyDataFrame                 df3;

    df1.load_data(std::move(idx1), std::make_pair("d1_col", d1));
    df2.load_data(std::move(idx2), std::make_pair("d1_col", d2));

    auto    vw2 = df2.get_view<double>( { "d1_col" });

    df3.load_data(std::move(idx3), std::make_pair("d1_col", d3));

    auto    vw3 = df3.get_view<double>( { "d1_col" });

    df1.load_column("d2_col", df1.combine<double>("d1_col", df2, df3, my_max));
    df1.load_column("d2_col_from_view",
                    df1.combine<double>("d1_col", vw2, vw3, my_max));

    StlVecType<double> result {
        1, 2, 5000, 4, 5, 6, 7, 8, 9, 10, 11, 7000, 13, 14, 15, 16, 17, 18,
        19, 20, 8000 };

    assert(df1.get_column<double>("d2_col") == result);
    assert(df1.get_column<double>("d2_col_from_view") == result);

    // 2 columns, df and view, functor passed as a temporary
    //
    {
        auto    r2 =
            df1.combine<double>(
                "d1_col", df2,
                [](const double &a, const double &b) { return a + b; });
        auto    r2v =
            df1.combine<double>(
                "d1_col", vw2,
                [](const double &a, const double &b) { return a + b; });

        assert(r2.size() == d1.size());
        assert(r2 == r2v);
        for (size_t i = 0; i < d1.size(); ++i)
            assert(r2[i] == d1[i] + d2[i]);
    }

    // 4 columns
    //
    {
        auto    r4 = df1.combine<double>(
                         "d1_col", df2, df3, df1,
                         [](const double &a, const double &b,
                            const double &c, const double &d)
                         { return a - b + c * 2.0 + d; });

        assert(r4.size() == d1.size());
        for (size_t i = 0; i < d1.size(); ++i)
            assert(r4[i] == d1[i] - d2[i] + d3[i] * 2.0 + d1[i]);
    }

    // The result length is the min length of the columns, and the functor is
    // called exactly once per row, in order
    //
    {
        MyDataFrame df_short;

        df_short.load_data(
            StlVecType<unsigned long> { 1, 2, 3, 4, 5 },
            std::make_pair("d1_col",
                           StlVecType<double> { 10, 20, 30, 40, 50 }));

        struct  Rec  {
            StlVecType<double>  seen;
            double operator() (const double &a, const double &b)  {
                seen.push_back(a);
                return (a * b);
            }
        } rec;
        auto    r = df1.combine<double>("d1_col", df_short, rec);

        assert(r.size() == 5);
        assert((rec.seen == StlVecType<double> { 1, 2, 100, 4, 5 }));
        assert((r == StlVecType<double> { 10, 40, 3000, 160, 250 }));
        assert((df_short.combine<double>("d1_col", df1, rec).size() == 5));
    }

    // Index column
    //
    {
        auto    ri = df1.combine<unsigned long>(
                         DF_INDEX_COL_NAME, df2,
                         [](const unsigned long &a, const unsigned long &b)
                         { return a + b; });

        assert(ri.size() == 21);
        assert(ri[0] == 246900 && ri[20] == 246946);
    }

    // Missing column or wrong type must throw, and must not create a column
    // in the (const) dataframes
    //
    {
        const MyDataFrame   &cdf1 = df1;
        const MyDataFrame   &cdf2 = df2;
        auto                fi =
           [](const int &a, const int &b) { return a + b; };
        auto                fd =
           [](const double &a, const double &b) { return a + b; };
        bool                missing = false;
        bool                wrong_type = false;

        try  { (void) cdf1.combine<double>("no_such_col", cdf2, fd); }
        catch (const ColNotFound &)  { missing = true; }
        try  { (void) cdf1.combine<int>("d1_col", cdf2, fi); }
        catch (const ColNotFound &)  { wrong_type = true; }

        assert(missing);
        assert(wrong_type);
        assert(cdf1.get_columns_info<int>().empty());
        assert(cdf2.get_columns_info<int>().empty());
    }
}

// -----------------------------------------------------------------------------

static void test_RSIVisitor()  {

    std::cout << "\nTesting RSIVisitor{  } ..." << std::endl;

    typedef StdDataFrame64<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        RSIVisitor<double, std::string, 64> rsi(return_policy::percentage);

        df.single_act_visit<double>("IBM_Close", rsi);
        assert(rsi.get_result().size() == 1721);
        assert(std::isnan(rsi.get_result()[0]));
        assert(std::isnan(rsi.get_result()[12]));
        assert(std::abs(rsi.get_result()[13] - 37.7276) < 0.0001);
        assert(std::abs(rsi.get_result()[22] - 24.2063) < 0.0001);
        assert(std::abs(rsi.get_result()[24] - 32.0117) < 0.0001);
        assert(std::abs(rsi.get_result()[28] - 50.8775) < 0.0001);
        assert(std::abs(rsi.get_result()[33] - 60.2834) < 0.0001);
        assert(std::abs(rsi.get_result()[1720] - 38.8171) < 0.0001);
        assert(std::abs(rsi.get_result()[1712] - 38.5199) < 0.0001);
        assert(std::abs(rsi.get_result()[1707] - 54.2967) < 0.0001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_remove_duplicates()  {

    std::cout << "\nTesting remove_duplicates( ) ..." << std::endl;

    MyDataFrame df;

    StlVecType<unsigned long>  idxvec =
        { 1UL, 2UL, 3UL, 10UL, 5UL, 7UL, 8UL, 12UL, 9UL, 12UL,
          10UL, 13UL, 10UL, 15UL, 14UL };
    StlVecType<double>         dblvec =
        { 0.0, 15.0, 14.0, 2.0, 15.0, 12.0, 11.0, 8.0, 7.0, 6.0,
          5.0, 4.0, 3.0, 9.0, 10.0 };
    StlVecType<double>         dblvec2 =
        { 100.0, 101.0, 102.0, 103.0, 101.0, 105.0, 106.55, 107.34, 1.8, 111.0,
          112.0, 113.0, 114.0, 115.0, 116.0 };
    StlVecType<int>            intvec = { 1, 2, 3, 4, 2, 8, 6, 7, 11, 14, 9 };
    StlVecType<std::string>    strvec =
        { "zz", "bb", "cc", "ww", "bb", "ff", "gg", "hh", "ii", "jj",
          "kk", "ll", "mm", "nn", "oo" };

    df.load_data(std::move(idxvec),
                 std::make_pair("dbl_col", dblvec),
                 std::make_pair("dbl_col_2", dblvec2),
                 std::make_pair("str_col", strvec));
    df.load_column("int_col",
                   std::move(intvec),
                   nan_policy::dont_pad_with_nans);

    StlVecType<double>         actual_d {
        100, 101, 102, 103, 105, 106.55, 107.34, 1.8, 111, 112, 113,
        114, 115, 116 };
    StlVecType<std::string>    actual_s {
        "zz", "bb", "cc", "ww", "ff", "gg", "hh",  "ii", "jj", "kk",
        "ll", "mm", "nn", "oo" };

    auto    vw =
        df.get_view<double, int, std::string>(
            { "dbl_col", "dbl_col_2", "str_col", "int_col" });
    auto    result1 =
        df.remove_duplicates<double, int, double, std::string, int>
            ("dbl_col", "int_col", false, remove_dup_spec::keep_first);
    auto    result_vw =
        vw.remove_duplicates<double, double, int, std::string,
                             double, std::string, int>
            ("dbl_col", "dbl_col_2", "int_col", "str_col",
             false, remove_dup_spec::keep_first);
    auto    result2 =
        df.remove_duplicates<double, double, int, std::string,
                             double, std::string, int>
            ("dbl_col", "dbl_col_2", "int_col", "str_col",
             false, remove_dup_spec::keep_first);

    assert(result2.get_index().size() == 14);
    assert(result2.get_column<double>("dbl_col_2") == actual_d);
    assert(result2.get_column<std::string>("str_col") == actual_s);

    assert(result_vw.get_index().size() == 14);

    auto    result3 =
        df.remove_duplicates<double, double, int, std::string,
                             double, std::string, int>
            ("dbl_col", "dbl_col_2", "int_col", "str_col",
             false, remove_dup_spec::keep_last);

    actual_d = StlVecType<double> {
        100, 102, 103, 101, 105, 106.55, 107.34, 1.8, 111, 112, 113,
        114, 115, 116 };
    actual_s = StlVecType<std::string> {
        "zz", "cc", "ww", "bb", "ff", "gg", "hh",  "ii", "jj", "kk",
        "ll", "mm", "nn", "oo" };
    assert(result3.get_index().size() == 14);
    assert(result3.get_column<double>("dbl_col_2") == actual_d);
    assert(result3.get_column<std::string>("str_col") == actual_s);

    auto    result4 =
        df.remove_duplicates<double, double, int, std::string,
                             double, std::string, int>
            ("dbl_col", "dbl_col_2", "int_col", "str_col",
             false, remove_dup_spec::keep_none);

    actual_d = StlVecType<double> {
        100, 102, 103, 105, 106.55, 107.34, 1.8, 111, 112, 113,
        114, 115, 116 };
    actual_s = StlVecType<std::string> {
        "zz", "cc", "ww", "ff", "gg", "hh",  "ii", "jj", "kk",
        "ll", "mm", "nn", "oo" };
    assert(result4.get_index().size() == 13);
    assert(result4.get_column<double>("dbl_col_2") == actual_d);
    assert(result4.get_column<std::string>("str_col") == actual_s);

    auto    result5 =
        df.remove_duplicates<double, double, int, std::string,
                             double, std::string, int>
            ("dbl_col", "dbl_col_2", "int_col", "str_col",
             true, remove_dup_spec::keep_none);

    actual_d = StlVecType<double> {
        100, 101, 102, 103, 101, 105, 106.55, 107.34, 1.8, 111, 112, 113,
        114, 115, 116 };
    actual_s = StlVecType<std::string> {
        "zz", "bb", "cc", "ww", "bb", "ff", "gg", "hh",  "ii", "jj", "kk",
        "ll", "mm", "nn", "oo" };
    assert(result5.get_index().size() == 15);
    assert(result5.get_column<double>("dbl_col_2") == actual_d);
    assert(result5.get_column<std::string>("str_col") == actual_s);

    auto    result6 =
        df.remove_duplicates<double, double, std::string, int>
            ("dbl_col", false, remove_dup_spec::keep_first);

    actual_d = StlVecType<double>
        { 100, 101, 102, 103, 105, 106.55, 107.34, 1.8, 111, 112, 113, 114,
          115, 116 };
    actual_s = StlVecType<std::string>
        { "zz", "bb", "cc", "ww", "ff", "gg", "hh", "ii", "jj", "kk", "ll",
          "mm", "nn", "oo" };
    assert(result6.get_index().size() == 14);
    assert(result6.get_column<double>("dbl_col_2") == actual_d);
    assert(result6.get_column<std::string>("str_col") == actual_s);

    auto        result7 =
        df.remove_duplicates<unsigned long, double, std::string, int>
            (DF_INDEX_COL_NAME, false, remove_dup_spec::keep_first);
    const auto  actual_idx = StlVecType<unsigned long>
        { 1UL, 2UL, 3UL, 10UL, 5UL, 7UL, 8UL, 12UL, 9UL, 13UL, 15UL, 14UL };

    StlVecType<double>      actual_d2 =
        { 100, 101, 102, 103, 101, 105, 106.55, 107.34, 1.8, 113, 115, 116 };
    StlVecType<std::string> actual_s2 =
        { "zz", "bb", "cc", "ww", "bb", "ff", "gg", "hh", "ii", "ll",
          "nn", "oo" };

    assert(result7.get_index() == actual_idx);
    assert(result7.get_column<double>("dbl_col_2") == actual_d2);
    assert(result7.get_column<std::string>("str_col") == actual_s2);
}

// -----------------------------------------------------------------------------

static void test_bucketize()  {

    std::cout << "\nTesting bucketize( ) ..." << std::endl;

    MyDataFrame df;

    try  {
        df.read("FORD.csv", io_format::csv2);

        auto        fut =
            df.bucketize_async(
                bucket_type::by_distance,
                100,
                LastVisitor<MyDataFrame::IndexType, MyDataFrame::IndexType>(),
                std::make_tuple("Date", "Date", LastVisitor<std::string>()),
                std::make_tuple("FORD_Close", "High", MaxVisitor<double>()),
                std::make_tuple("FORD_Close", "Low", MinVisitor<double>()),
                std::make_tuple("FORD_Close", "Open", FirstVisitor<double>()),
                std::make_tuple("FORD_Close", "Close", LastVisitor<double>()),
                std::make_tuple("FORD_Close", "Mean", MeanVisitor<double>()),
                std::make_tuple("FORD_Close", "Std", StdVisitor<double>()),
                std::make_tuple("FORD_Volume", "Volume", SumVisitor<long>()));
        MyDataFrame result = fut.get();

        result.write<std::ostream, std::string, double, long>
            (std::cout, io_format::csv2);

        // FORD index is just an increasing number starting from 0.
        // So, by_count should give the same result as by_distance
        //
        auto        fut2 =
            df.bucketize_async(
                bucket_type::by_count,
                100,
                LastVisitor<MyDataFrame::IndexType, MyDataFrame::IndexType>(),
                std::make_tuple("Date", "Date", LastVisitor<std::string>()),
                std::make_tuple("FORD_Close", "High", MaxVisitor<double>()),
                std::make_tuple("FORD_Close", "Low", MinVisitor<double>()),
                std::make_tuple("FORD_Close", "Open", FirstVisitor<double>()),
                std::make_tuple("FORD_Close", "Close", LastVisitor<double>()),
                std::make_tuple("FORD_Close", "Mean", MeanVisitor<double>()),
                std::make_tuple("FORD_Close", "Std", StdVisitor<double>()),
                std::make_tuple("FORD_Volume", "Volume", SumVisitor<long>()));
        MyDataFrame result2 = fut2.get();

        assert((result.is_equal<double, std::string, long>(result2)));

        auto    vw =
            df.get_view<double, long, std::string>(
                { "FORD_Close", "FORD_Volume", "Date" });
        auto    result3 =
            vw.bucketize(
                bucket_type::by_count,
                100,
                LastVisitor<MyDataFrame::IndexType, MyDataFrame::IndexType>(),
                std::make_tuple("Date", "Date", LastVisitor<std::string>()),
                std::make_tuple("FORD_Close", "High", MaxVisitor<double>()),
                std::make_tuple("FORD_Close", "Low", MinVisitor<double>()),
                std::make_tuple("FORD_Close", "Open", FirstVisitor<double>()),
                std::make_tuple("FORD_Close", "Close", LastVisitor<double>()),
                std::make_tuple("FORD_Close", "Mean", MeanVisitor<double>()),
                std::make_tuple("FORD_Close", "Std", StdVisitor<double>()),
                std::make_tuple("FORD_Volume", "Volume", SumVisitor<long>()));

        assert((result.get_column<double>("Open")[4] ==
                    result3.get_column<double>("Open")[4]));
        assert((result.get_column<long>("Volume")[23] ==
                    result3.get_column<long>("Volume")[23]));
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_groupby()  {

    std::cout << "\nTesting groupby( ) ..." << std::endl;

    StlVecType<unsigned long>  ulgvec2 =
        { 123450, 123451, 123452, 123450, 123455, 123450, 123449,
          123450, 123451, 123450, 123452, 123450, 123455, 123450,
          123454, 123450, 123450, 123457, 123458, 123459, 123450,
          123441, 123442, 123432, 123450, 123450, 123435, 123450 };
    StlVecType<unsigned long>  xulgvec2 = ulgvec2;
    StlVecType<int>            intvec2 =
        { 1, 2, 3, 4, 5, 3, 7, 3, 9, 10, 3, 2, 3, 14,
          2, 2, 2, 3, 2, 3, 3, 3, 3, 3, 36, 2, 45, 2 };
    StlVecType<double>         xdblvec2 =
        { 10, 20, 11, 11, 30, 40, 50, 40, 60, 70, 80, 90, 50, 100, 11, 25, 20,
          30, 1, 3, 4, 12, 6, 2, 3, 10, 4, 5 };
    StlVecType<double>         dblvec22 =
        { 0.998, 1.545, 0.056, 0.15678, 1.545, 0.923, 0.06743,
          0.1, -1.545, 0.07865, -0.9999, 1.545, 0.1002, -0.8888,
          0.14, 0.0456, -1.545, -0.8999, 0.01119, 0.8002, -1.545,
          0.2, 0.1056, 0.87865, -0.6999, 1.545, 0.1902, -1.545 };
    StlVecType<std::string>    strvec2 =
        { "A", "B", "C", "D", "X", "Y", "W", "P", "Z", "S", "M", "B",
          "A", "H", "X", "Q", "V", "P", "W", "K", "I", "L", "J", "N",
          "Y", "G", "T", "U" };

    MyDataFrame df;

    df.load_data(std::move(ulgvec2),
                 std::make_pair("xint_col", intvec2),
                 std::make_pair("dbl_col", xdblvec2),
                 std::make_pair("dbl_col_2", dblvec22),
                 std::make_pair("str_col", strvec2),
                 std::make_pair("ul_col", xulgvec2));

    auto    vw =
        df.get_view<double, int, unsigned long, std::string>(
            { "xint_col", "dbl_col", "dbl_col_2", "str_col", "ul_col" });
    auto    fut1 =
        df.groupby1_async<unsigned long>
            (DF_INDEX_COL_NAME,
             LastVisitor<MyDataFrame::IndexType, MyDataFrame::IndexType>(),
             std::make_tuple("str_col", "sum_str", SumVisitor<std::string>()),
             std::make_tuple("xint_col", "max_int", MaxVisitor<int>()),
             std::make_tuple("xint_col", "min_int", MinVisitor<int>()),
             std::make_tuple("dbl_col", "sum_dbl", SumVisitor<double>()));
    auto    result1 = fut1.get();
    auto    result1_from_vw =
        vw.groupby1<unsigned long>
            (DF_INDEX_COL_NAME,
             LastVisitor<decltype(vw)::IndexType, decltype(vw)::IndexType>(),
             std::make_tuple("str_col", "sum_str", SumVisitor<std::string>()),
             std::make_tuple("xint_col", "max_int", MaxVisitor<int>()),
             std::make_tuple("xint_col", "min_int", MinVisitor<int>()),
             std::make_tuple("dbl_col", "sum_dbl", SumVisitor<double>()));

    result1.write<std::ostream, std::string, double, int>
        (std::cout, io_format::csv2);
    assert(result1.get_index()[4] == result1_from_vw.get_index()[4]);
    assert((result1.get_column<int>("max_int")[8] ==
                result1_from_vw.get_column<int>("max_int")[8]));

    auto    fut2 =
        df.groupby1_async<unsigned long>
            ("ul_col",
             LastVisitor<MyDataFrame::IndexType, MyDataFrame::IndexType>(),
             std::make_tuple("str_col", "sum_str", SumVisitor<std::string>()),
             std::make_tuple("xint_col", "max_int", MaxVisitor<int>()),
             std::make_tuple("xint_col", "min_int", MinVisitor<int>()),
             std::make_tuple("dbl_col", "sum_dbl", SumVisitor<double>()));
    auto    result2 = fut2.get();

    result2.write<std::ostream, std::string, double, int, unsigned long>
        (std::cout, io_format::csv2);

    auto    fut3 =
        df.groupby1_async<double>
            ("dbl_col_2",
             MaxVisitor<MyDataFrame::IndexType, MyDataFrame::IndexType>(),
             std::make_tuple("str_col", "sum_str", SumVisitor<std::string>()),
             std::make_tuple("xint_col", "max_int", MaxVisitor<int>()),
             std::make_tuple("xint_col", "min_int", MinVisitor<int>()),
             std::make_tuple("dbl_col", "sum_dbl", SumVisitor<double>()));
    auto    result3 = fut3.get();

    result3.write<std::ostream, std::string, double, int>
        (std::cout, io_format::csv2);
}

// -----------------------------------------------------------------------------

static void test_groupby_2()  {

// Due to a bug in MS VC++ compiler being used by appveyor, this cannot be
// compiled by them
//
#ifndef _MSC_VER

    std::cout << "\nTesting groupby_2( ) ..." << std::endl;

    StlVecType<unsigned long>  ulgvec2 =
        { 123450, 123451, 123452, 123450, 123455, 123450, 123449,
          123450, 123451, 123450, 123452, 123450, 123455, 123450,
          123454, 123450, 123450, 123457, 123458, 123459, 123450,
          123441, 123442, 123432, 123450, 123450, 123435, 123450 };
    StlVecType<unsigned long>  xulgvec2 = ulgvec2;
    StlVecType<int>            intvec2 =
        { 1, 2, 3, 4, 5, 3, 7, 3, 9, 10, 3, 2, 3, 14,
          2, 2, 2, 3, 2, 3, 3, 3, 3, 3, 36, 2, 45, 2 };
    StlVecType<double>         xdblvec2 =
        { 10, 20, 11, 11, 30, 40, 50, 40, 60, 70, 80, 90, 50, 100, 11, 25, 20,
          30, 1, 3, 4, 12, 6, 2, 3, 10, 4, 5 };
    StlVecType<double>         dblvec22 =
        { 0.998, 1.545, 0.056, 0.15678, 1.545, 0.923, 0.06743,
          0.1, -1.545, 0.07865, -0.9999, 1.545, 0.1002, -0.8888,
          0.14, 0.0456, -1.545, -0.8999, 0.01119, 0.8002, -1.545,
          0.2, 0.1056, 0.87865, -0.6999, 1.545, 0.1902, -1.545 };
    StlVecType<std::string>    strvec2 =
        { "A", "B", "C", "D", "X", "Y", "W", "P", "Z", "S", "M", "B",
          "A", "H", "X", "Q", "V", "P", "W", "K", "I", "L", "J", "N",
          "Y", "G", "T", "U" };
    StlVecType<double>         dblvec33 =
        { 0.998, 1.545, 0.056, 0.15678, 1.545, std::sqrt(-1), 0.06743,
          0.1, -1.545, std::sqrt(-1), -0.9999, 1.545, 0.1002, -0.8888,
          0.14, 0.0456, -1.545, -0.8999, std::sqrt(-1), 0.8002, -1.545,
          0.2, 0.1056, 0.87865, -0.6999, std::sqrt(-1), 0.1902, -1.545 };
    MyDataFrame                df;

    df.load_data(std::move(ulgvec2),
                 std::make_pair("xint_col", intvec2),
                 std::make_pair("dbl_col", xdblvec2),
                 std::make_pair("dbl_col_2", dblvec22),
                 std::make_pair("dbl_col_3", dblvec33),
                 std::make_pair("str_col", strvec2),
                 std::make_pair("ul_col", xulgvec2));

    auto    vw =
        df.get_view<double, int, unsigned long, std::string>(
            { "xint_col", "dbl_col", "dbl_col_2", "str_col", "ul_col" });
    auto    result1 =
        df.groupby2<unsigned long, double>
            (DF_INDEX_COL_NAME,
             "dbl_col_2",
             LastVisitor<MyDataFrame::IndexType, MyDataFrame::IndexType>(),
             std::make_tuple("str_col", "sum_str", SumVisitor<std::string>()),
             std::make_tuple("xint_col", "max_int", MaxVisitor<int>()),
             std::make_tuple("xint_col", "min_int", MinVisitor<int>()),
             std::make_tuple("dbl_col_2", "cnt_dbl", CountVisitor<double>()),
             std::make_tuple("dbl_col", "sum_dbl", SumVisitor<double>()));
    auto    result1_from_vw =
        vw.groupby2<unsigned long, double>
            (DF_INDEX_COL_NAME,
             "dbl_col_2",
             LastVisitor<MyDataFrame::IndexType, MyDataFrame::IndexType>(),
             std::make_tuple("str_col", "sum_str", SumVisitor<std::string>()),
             std::make_tuple("xint_col", "max_int", MaxVisitor<int>()),
             std::make_tuple("xint_col", "min_int", MinVisitor<int>()),
             std::make_tuple("dbl_col_2", "cnt_dbl", CountVisitor<double>()),
             std::make_tuple("dbl_col", "sum_dbl", SumVisitor<double>()));

    result1.write<std::ostream, std::string, double, std::size_t, int>
        (std::cout, io_format::csv2);
    assert(result1.get_index()[4] == result1_from_vw.get_index()[4]);
    assert((result1.get_column<int>("max_int")[8] ==
                result1_from_vw.get_column<int>("max_int")[8]));

    auto    result2 =
        df.groupby2<double, unsigned long>
            ("dbl_col_2",
             DF_INDEX_COL_NAME,
             MinVisitor<MyDataFrame::IndexType, MyDataFrame::IndexType>(),
             std::make_tuple("str_col", "sum_str", SumVisitor<std::string>()),
             std::make_tuple("xint_col", "max_int", MaxVisitor<int>()),
             std::make_tuple("xint_col", "min_int", MinVisitor<int>()),
             std::make_tuple("dbl_col_2", "cnt_dbl", CountVisitor<double>()),
             std::make_tuple("dbl_col", "sum_dbl", SumVisitor<double>()));

    result2.write<std::ostream, std::string, double, std::size_t, int>
        (std::cout, io_format::csv2);

    auto    result3 =
        df.groupby2<double, int>
            ("dbl_col_2",
             "xint_col",
             MaxVisitor<MyDataFrame::IndexType, MyDataFrame::IndexType>(),
             std::make_tuple("str_col", "sum_str", SumVisitor<std::string>()),
             std::make_tuple("xint_col", "max_int", MaxVisitor<int>()),
             std::make_tuple("xint_col", "min_int", MinVisitor<int>()),
             std::make_tuple("dbl_col_2", "cnt_dbl", CountVisitor<double>()),
             std::make_tuple("dbl_col", "sum_dbl", SumVisitor<double>()));

    result3.write<std::ostream, std::string, double, std::size_t, int>
        (std::cout, io_format::csv2);

    auto    result4 =
        df.groupby2<int, double>
            ("xint_col",
             "dbl_col_2",
             FirstVisitor<MyDataFrame::IndexType, MyDataFrame::IndexType>(),
             std::make_tuple("str_col", "sum_str", SumVisitor<std::string>()),
             std::make_tuple("xint_col", "max_int", MaxVisitor<int>()),
             std::make_tuple("xint_col", "min_int", MinVisitor<int>()),
             std::make_tuple("dbl_col_2", "cnt_dbl", CountVisitor<double>()),
             std::make_tuple("dbl_col", "sum_dbl", SumVisitor<double>()));

    result4.write<std::ostream, std::string, double, std::size_t, int>
        (std::cout, io_format::csv2);

    auto    result5 =
        df.groupby2<std::string, unsigned long>
            ("str_col",
             DF_INDEX_COL_NAME,
             FirstVisitor<MyDataFrame::IndexType, MyDataFrame::IndexType>(),
             std::make_tuple("str_col", "sum_str", SumVisitor<std::string>()),
             std::make_tuple("xint_col", "max_int", MaxVisitor<int>()),
             std::make_tuple("xint_col", "min_int", MinVisitor<int>()),
             std::make_tuple("dbl_col_2", "cnt_dbl", CountVisitor<double>()),
             std::make_tuple("dbl_col", "sum_dbl", SumVisitor<double>()));

    result5.write<std::ostream, std::string, double, std::size_t, int>
        (std::cout, io_format::csv2);

#endif // !_MSC_VER
}

// -----------------------------------------------------------------------------

static void test_groupby_3()  {

// Due to a bug in MS VC++ compiler being used by appveyor, this cannot be
// compiled by them
//
#ifndef _MSC_VER

    std::cout << "\nTesting groupby_3( ) ..." << std::endl;

    StlVecType<unsigned long>  ulgvec2 =
        { 1, 2, 2, 2, 3, 4, 5, 5, 6, 6, 6, 7, 8, 9, 10, 10, 10, 11, 11, 11, 12,
          13, 13, 14, 15, 16, 17, 17 };
    StlVecType<unsigned long>  xulgvec2 = ulgvec2;
    StlVecType<int>            intvec2 =
        { 1, 2, 3, 4, 5, 3, 7, 3, 9, 10, 3, 2, 3, 14,
          2, 2, 2, 3, 2, 3, 3, 3, 3, 3, 36, 2, 45, 2 };
    StlVecType<double>         xdblvec2 =
        { 10, 20, 20, 11, 30, 40, 50, 50, 50, 50, 80, 90, 50, 11, 11, 25, 20,
          30, 1, 2, 2, 2, 6, 2, 3, 10, 4, 5 };
    StlVecType<double>         dblvec22 =
        { 0.998, 1.545, 0.056, 0.15678, 1.545, 0.923, 0.06743,
          0.1, -1.545, 0.07865, -0.9999, 1.545, 0.1002, -0.8888,
          0.14, 0.0456, -1.545, -0.8999, 0.01119, 0.8002, -1.545,
          0.2, 0.1056, 0.87865, -0.6999, 1.545, 0.1902, -1.545 };
    StlVecType<std::string>    strvec2 =
        { "A", "A", "A", "B", "C", "C", "C", "C", "Z", "S", "M", "B",
          "A", "H", "X", "B", "Y", "Y", "W", "K", "K", "K", "J", "N",
          "Y", "G", "K", "B" };

    MyDataFrame df;

    df.load_data(std::move(ulgvec2),
                 std::make_pair("xint_col", intvec2),
                 std::make_pair("dbl_col", xdblvec2),
                 std::make_pair("dbl_col_2", dblvec22),
                 std::make_pair("str_col", strvec2),
                 std::make_pair("ul_col", xulgvec2));

    auto    vw =
        df.get_view<double, int, unsigned long, std::string>(
            { "xint_col", "dbl_col", "dbl_col_2", "str_col", "ul_col" });
    auto    result1 =
        df.groupby3<double, unsigned long, std::string>
            ("dbl_col",
             DF_INDEX_COL_NAME,
             "str_col",
             LastVisitor<MyDataFrame::IndexType, MyDataFrame::IndexType>(),
             std::make_tuple("str_col", "sum_str", SumVisitor<std::string>()),
             std::make_tuple("xint_col", "max_int", MaxVisitor<int>()),
             std::make_tuple("xint_col", "min_int", MinVisitor<int>()),
             std::make_tuple("dbl_col_2", "cnt_dbl", CountVisitor<double>()),
             std::make_tuple("dbl_col", "sum_dbl", SumVisitor<double>()));
    auto    result1_from_vw =
        vw.groupby3<double, unsigned long, std::string>
            ("dbl_col",
             DF_INDEX_COL_NAME,
             "str_col",
             LastVisitor<MyDataFrame::IndexType, MyDataFrame::IndexType>(),
             std::make_tuple("str_col", "sum_str", SumVisitor<std::string>()),
             std::make_tuple("xint_col", "max_int", MaxVisitor<int>()),
             std::make_tuple("xint_col", "min_int", MinVisitor<int>()),
             std::make_tuple("dbl_col_2", "cnt_dbl", CountVisitor<double>()),
             std::make_tuple("dbl_col", "sum_dbl", SumVisitor<double>()));

    result1.write<std::ostream, std::string, double, std::size_t, int>
        (std::cout, io_format::csv2);
    assert(result1.get_index()[4] == result1_from_vw.get_index()[4]);
    assert((result1.get_column<int>("max_int")[8] ==
                result1_from_vw.get_column<int>("max_int")[8]));

#endif // !_MSC_VER
}

// -----------------------------------------------------------------------------

static void test_io_format_csv2()  {

    std::cout << "\nTesting io_format_csv2( ) ..." << std::endl;

    StlVecType<unsigned long>  ulgvec2 =
        { 123450, 123451, 123452, 123450, 123455, 123450, 123449,
          123450, 123451, 123450, 123452, 123450, 123455, 123450,
          123454, 123450, 123450, 123457, 123458, 123459, 123450,
          123441, 123442, 123432, 123450, 123450, 123435, 123450 };
    StlVecType<unsigned long>  xulgvec2 = ulgvec2;
    StlVecType<int>            intvec2 =
        { 1, 2, 3, 4, 5, 3, 7, 3, 9, 10, 3, 2, 3, 14,
          2, 2, 2, 3, 2, 3, 3, 3, 3, 3, 36, 2, 45, 2 };
    StlVecType<double>         xdblvec2 =
        { 1.2345, 2.2345, 3.2345, 4.2345, 5.2345, 3.0, 0.9999,
          10.0, 4.25, 0.009, 8.0, 2.2222, 3.3333,
          11.0, 5.25, 1.009, 2.111, 9.0, 3.2222, 4.3333,
          12.0, 6.25, 2.009, 3.111, 10.0, 4.2222, 5.3333 };
    StlVecType<double>         dblvec22 =
        { 0.998, 0.3456, 0.056, 0.15678, 0.00345, 0.923, 0.06743,
          0.1, 0.0056, 0.07865, 0.0111, 0.1002, -0.8888,
          0.14, 0.0456, 0.078654, -0.8999, 0.8002, -0.9888,
          0.2, 0.1056, 0.87865, -0.6999, 0.4111, 0.1902, -0.4888 };
    StlVecType<std::string>    strvec2 =
        { "4% of something", "Description 4/5", "This is bad",
          "3.4% of GDP", "Market drops", "Market pulls back",
          "$15 increase", "Running fast", "C++14 development",
          "Some explanation", "More strings", "Bonds vs. Equities",
          "Almost done", "XXXX04",
          "XXXX2", "XXXX3", "XXXX4", "XXXX4", "XXXX5", "XXXX6",
          "XXXX7", "XXXX10", "XXXX11", "XXXX02", "XXXX03" };
    StlVecType<bool>           boolvec =
        { true, true, true, false, false, true };

    MyDataFrame df;

    df.load_data(std::move(ulgvec2), std::make_pair("ul_col", xulgvec2));
    df.load_column("xint_col",
                   std::move(intvec2),
                   nan_policy::dont_pad_with_nans);
    df.load_column("str_col",
                   std::move(strvec2),
                   nan_policy::dont_pad_with_nans);
    df.load_column("dbl_col",
                   std::move(xdblvec2),
                   nan_policy::dont_pad_with_nans);
    df.load_column("dbl_col_2",
                   std::move(dblvec22),
                   nan_policy::dont_pad_with_nans);
    df.load_column("bool_col",
                   std::move(boolvec),
                   nan_policy::dont_pad_with_nans);

    df.write<std::ostream,
             int,
             unsigned long,
             double,
             bool,
             std::string>(std::cout, io_format::csv2);

    MyDataFrame df_read;

    try  {
        df_read.read("csv2_format_data.csv", io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
    df_read.write<std::ostream,
                  int,
                  unsigned long,
                  double,
                  bool,
                  std::string>(std::cout, io_format::csv2);
}

// -----------------------------------------------------------------------------

static void test_BoxCoxVisitor()  {

    std::cout << "\nTesting BoxCoxVisitor{ } ..." << std::endl;

    using MyDataFrame = StdDataFrame<unsigned long>;

    const size_t            item_cnt = 16;
    MyDataFrame             df;
    RandGenParams<double>   p;

    p.mean = 5.6;
    p.std = 0.5;
    p.seed = 123;
    p.min_value = -15;
    p.max_value = 30;

    df.load_data(MyDataFrame::gen_sequence_index(0, item_cnt, 1),
                 std::make_pair("lognormal",
                                gen_lognormal_dist<double>(item_cnt, p)),
                 std::make_pair("normal",
                                gen_normal_dist<double>(item_cnt, p)),
                 std::make_pair("uniform_real",
                                gen_uniform_real_dist<double>(item_cnt, p)));

    BoxCoxVisitor<double>   bc_v1(box_cox_type::original, 1.5, true);
    const auto              &result1 =
        df.single_act_visit<double>("lognormal", bc_v1).get_result();
    BoxCoxVisitor<double>   bc_v2(box_cox_type::original, 1.5, false);
    const auto              &result2 =
        df.single_act_visit<double>("uniform_real", bc_v2).get_result();
    BoxCoxVisitor<double>   bc_v3(box_cox_type::modulus, -0.5, false);
    const auto              &result3 =
        df.single_act_visit<double>("uniform_real", bc_v3).get_result();
    BoxCoxVisitor<double>   bc_v4(box_cox_type::exponential, -0.5, false);
    const auto              &result4 =
        df.single_act_visit<double>("uniform_real", bc_v4).get_result();

    assert(result1.size() == item_cnt);
    assert(result2.size() == item_cnt);
    assert(result3.size() == item_cnt);
    assert(result4.size() == item_cnt);

    assert(std::fabs(result1[0] - 0.870871) < 0.000001);
    assert(std::fabs(result1[8] - -0.047667) < 0.000001);
    assert(std::fabs(result1[15] - 0.059915) < 0.000001);

    assert(std::fabs(result2[0] - 25.9053) < 0.0001);
    assert(std::fabs(result2[8] - 134.035) < 0.001);
    assert(std::fabs(result2[15] - 177.17) < 0.01);

    assert(std::fabs(result3[0] - -0.55133) < 0.00001);
    assert(std::fabs(result3[8] - 1.58168) < 0.00001);
    assert(std::fabs(result3[15] - 1.63402) < 0.00001);

    assert(std::fabs(result4[0] - -1.14604) < 0.00001);
    assert(std::fabs(result4[8] - 1.99996) < 0.00001);
    assert(std::fabs(result4[15] - 2.0) < 0.01);

    // Now multidimensional data
    //
    RandGenParams<double>   p2;

    p2.seed = 123;
    p2.min_value = -1.0;
    p2.max_value = 5.0;

    constexpr std::size_t   dim { 3 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    // Generate and load 3 random columns
    //
    auto    rand_vec =
        gen_uniform_real_dist<double>(df.get_index().size() * dim, p2);

    std::vector<ary_col_t>  array_col(df.get_index().size());
    std::vector<vec_col_t>  vector_col(df.get_index().size());

    for (std::size_t i { 0 }, j { 0 }; j < rand_vec.size(); ++i)  {
        vector_col[i].resize(dim);
        for (std::size_t d { 0 }; d < dim; ++d)
            array_col[i][d] = vector_col[i][d] = rand_vec[j++];
    }
    df.load_column<ary_col_t>("array_col", std::move(array_col));
    df.load_column<vec_col_t>("vector_col", std::move(vector_col));

    BoxCoxVisitor<ary_col_t>    ary_bc_m(box_cox_type::modulus, -0.5, false);
    const auto                  &ary_res_m =
        df.single_act_visit<ary_col_t>("array_col", ary_bc_m).get_result();
    BoxCoxVisitor<vec_col_t>    vec_bc_m(box_cox_type::modulus, -0.5, false);
    const auto                  &vec_res_m =
        df.single_act_visit<vec_col_t>("vector_col", vec_bc_m).get_result();

    assert(ary_res_m.size() == item_cnt);
    assert(vec_res_m.size() == item_cnt);

    assert(std::fabs(ary_res_m[0][1] - 0.904972) < 0.000001);
    assert(std::fabs(ary_res_m[8][0] - 0.921917) < 0.000001);
    assert(std::fabs(ary_res_m[15][2] - -0.248427) < 0.000001);
    assert(std::fabs(vec_res_m[0][1] - 0.904972) < 0.000001);
    assert(std::fabs(vec_res_m[8][0] - 0.921917) < 0.000001);
    assert(std::fabs(vec_res_m[15][2] - -0.248427) < 0.000001);

    BoxCoxVisitor<ary_col_t>    ary_bc_o(box_cox_type::original, -0.5, false);
    const auto                  &ary_res_o =
        df.single_act_visit<ary_col_t>("array_col", ary_bc_o).get_result();
    BoxCoxVisitor<vec_col_t>    vec_bc_o(box_cox_type::original, -0.5, false);
    const auto                  &vec_res_o =
        df.single_act_visit<vec_col_t>("vector_col", vec_bc_o).get_result();

    assert(ary_res_o.size() == item_cnt);
    assert(vec_res_o.size() == item_cnt);

    assert(std::fabs(ary_res_o[0][1] - 0.903587) < 0.000001);
    assert(std::fabs(ary_res_o[8][0] - 0.920595) < 0.000001);
    assert(std::fabs(ary_res_o[15][2] - -0.411572) < 0.000001);
    assert(std::fabs(vec_res_o[0][1] - 0.903587) < 0.000001);
    assert(std::fabs(vec_res_o[8][0] - 0.920595) < 0.000001);
    assert(std::fabs(vec_res_o[15][2] - -0.411572) < 0.000001);

    BoxCoxVisitor<ary_col_t>    ary_bc_gm(
        box_cox_type::geometric_mean, -0.5, false);
    const auto                  &ary_res_gm =
        df.single_act_visit<ary_col_t>("array_col", ary_bc_gm).get_result();
    BoxCoxVisitor<vec_col_t>    vec_bc_gm(
        box_cox_type::geometric_mean, -0.5, false);
    const auto                  &vec_res_gm =
        df.single_act_visit<vec_col_t>("vector_col", vec_bc_gm).get_result();

    assert(ary_res_gm.size() == item_cnt);
    assert(vec_res_gm.size() == item_cnt);

    assert(std::fabs(ary_res_gm[0][1] - 0.56114) < 0.00001);
    assert(std::fabs(ary_res_gm[8][0] - 4.00197) < 0.00001);
    assert(std::fabs(ary_res_gm[15][2] - -0.844804) < 0.000001);
    assert(std::fabs(vec_res_gm[0][1] - 0.56114) < 0.00001);
    assert(std::fabs(vec_res_gm[8][0] - 4.00197) < 0.00001);
    assert(std::fabs(vec_res_gm[15][2] - -0.844804) < 0.000001);
}

// -----------------------------------------------------------------------------

static void test_NormalizeVisitor()  {

    std::cout << "\nTesting NormalizeVisitor{ } ..." << std::endl;

    StlVecType<unsigned long>  ulgvec2 =
        { 123450, 123451, 123452, 123450, 123455, 123450, 123449,
          123450, 123451, 123450, 123452, 123450, 123455, 123450,
          123454, 123450, 123450, 123457, 123458, 123459, 123450,
          123441, 123442, 123432, 123450, 123450, 123435, 123450 };
    StlVecType<double>         dblvec =
        { 1.2345, 2.2345, 3.2345, 4.2345, 5.2345, 3.0, 0.9999,
          10.0, 4.25, 0.009, 8.0, 2.2222, 3.3333, 15.6,
          11.0, 5.25, 1.009, 2.111, 9.0, 3.2222, 4.3333,
          12.0, 6.25, 2.009, 3.111, 10.0, 4.2222, 5.3333 };

    MyDataFrame df;

    df.load_data(std::move(ulgvec2), std::make_pair("dbl_col", dblvec));

    // Do various Normalize testing
    //
    NormalizeVisitor<double, unsigned long, 64> norm_v;  // min_max method
    auto                                        result =
        df.single_act_visit<double>("dbl_col", norm_v).get_result();
    StlVecType<double>                          norm_result = {
        0.078603, 0.142743, 0.206882, 0.271022, 0.335161, 0.191841, 0.0635559,
        0.640818, 0.272016, 0, 0.512539, 0.141954, 0.213219, 1, 0.704958,
        0.336155, 0.0641396, 0.134821, 0.576679, 0.206093, 0.277359, 0.769098,
        0.400295, 0.128279, 0.198961, 0.640818, 0.270233, 0.341498,
    };
    double                                      sum { 0 };

    for (size_t i = 0; i < result.size(); ++i)
       assert(fabs(result[i] - norm_result[i]) < 0.00001);
    for (const auto &r : result)
        sum += r;
    assert(fabs(sum - 9.11974) < 0.00001);

    //
    NormalizeVisitor<double, unsigned long, 64> norm_simple {
        normalization_type::simple
    };
    StlVecType<double>                          result_simple = {
        0.00866693, 0.0156875, 0.0227081, 0.0297287, 0.0367493, 0.0210618,
        0.0070199, 0.070206, 0.0298376, 6.31854e-05, 0.0561648, 0.0156012,
        0.0234018, 0.109521, 0.0772266, 0.0368582, 0.00708379, 0.0148205,
        0.0631854, 0.0226218, 0.0304224, 0.0842472, 0.0438788, 0.0141044,
        0.0218411, 0.070206, 0.0296424, 0.037443
    };

    result = df.single_act_visit<double>("dbl_col", norm_simple).get_result();
    for (size_t i = 0; i < result.size(); ++i)
       assert(fabs(result[i] - result_simple[i]) < 0.00001);
    sum = 0;
    for (const auto &r : result)
        sum += r;
    assert(sum == 1.0);

    //
    NormalizeVisitor<double, unsigned long, 64> norm_euclidean {
        normalization_type::euclidean
    };
    StlVecType<double>                          result_euclidean = {
        0.0368709, 0.0667379, 0.0966049, 0.126472, 0.156339, 0.0896011,
        0.029864, 0.29867, 0.126935, 0.000268803, 0.238936, 0.0663705,
        0.0995558, 0.465926, 0.328537, 0.156802, 0.0301358, 0.0630493,
        0.268803, 0.0962376, 0.129423, 0.358404, 0.186669, 0.0600029,
        0.0929163, 0.29867, 0.126105, 0.15929
    };

    result =
        df.single_act_visit<double>("dbl_col", norm_euclidean).get_result();
    for (size_t i = 0; i < result.size(); ++i)
       assert(fabs(result[i] - result_euclidean[i]) < 0.00001);
    sum = 0;
    for (const auto &r : result)
        sum += r;
    assert(fabs(sum - 4.2542) < 0.0001);

    //
    NormalizeVisitor<double, unsigned long, 64> norm_maxi {
        normalization_type::maxi
    };
    StlVecType<double>                          result_maxi = {
        0.0791346, 0.143237, 0.20734, 0.271442, 0.335545, 0.192308, 0.0640962,
        0.641026, 0.272436, 0.000576923, 0.512821, 0.142449, 0.213673, 1,
        0.705128, 0.336538, 0.0646795, 0.135321, 0.576923, 0.206551, 0.277776,
        0.769231, 0.400641, 0.128782, 0.199423, 0.641026, 0.270654, 0.341878
    };

    result = df.single_act_visit<double>("dbl_col", norm_maxi).get_result();
    for (size_t i = 0; i < result.size(); ++i)
       assert(fabs(result[i] - result_maxi[i]) < 0.00001);
    sum = 0;
    for (const auto &r : result)
        sum += r;
    assert(fabs(sum - 9.13063) < 0.00001);

    //
    NormalizeVisitor<double, unsigned long, 64> norm_z_score {
        normalization_type::z_score
    };
    StlVecType<double>                          result_z_score = {
        -1.00542, -0.744444, -0.48347, -0.222497, 0.0384758, -0.544669,
        -1.06664, 1.28214, -0.218452, -1.32524, 0.760197, -0.747654, -0.457686,
        2.74359, 1.54312, 0.0425209, -1.06427, -0.776674, 1.02117, -0.48668,
        -0.196713, 1.80409, 0.303494, -0.803293, -0.515701, 1.28214, -0.225707,
        0.06426
    };

    result = df.single_act_visit<double>("dbl_col", norm_z_score).get_result();
    for (size_t i = 0; i < result.size(); ++i)
       assert(fabs(result[i] - result_z_score[i]) < 0.00001);
    sum = 0;
    for (const auto &r : result)
        sum += r;
    assert(fabs(sum - 0.0) < 0.000000000001);

    //
    NormalizeVisitor<double, unsigned long, 64> norm_decimal_scaling {
        normalization_type::decimal_scaling
    };
    StlVecType<double>                          result_decimal_scaling = {
        0.012345, 0.022345, 0.032345, 0.042345, 0.052345, 0.03, 0.009999,
        0.1, 0.0425, 9e-05, 0.08, 0.022222, 0.033333, 0.156, 0.11, 0.0525,
        0.01009, 0.02111, 0.09, 0.032222, 0.043333, 0.12, 0.0625, 0.02009,
        0.03111, 0.1, 0.042222, 0.053333
    };

    result = df.single_act_visit<double>("dbl_col",
                                         norm_decimal_scaling).get_result();
    for (size_t i = 0; i < result.size(); ++i)
       assert(fabs(result[i] - result_decimal_scaling[i]) < 0.00001);
    sum = 0;
    for (const auto &r : result)
        sum += r;
    assert(fabs(sum - 1.42438) < 0.00001);

    //
    NormalizeVisitor<double, unsigned long, 64> norm_log_transform {
        normalization_type::log_transform
    };
    StlVecType<double>                          result_log_transform = {
        0.210666, 0.804017, 1.17387, 1.44327, 1.65527, 1.09861, -0.000100005,
        2.30259, 1.44692, -4.71053, 2.07944, 0.798498, 1.20396, 2.74727,
        2.3979, 1.65823, 0.00895974, 0.747162, 2.19722, 1.17006, 1.46633,
        2.48491, 1.83258, 0.697637, 1.13494, 2.30259, 1.44036, 1.67397
    };

    result = df.single_act_visit<double>("dbl_col",
                                         norm_log_transform).get_result();
    for (size_t i = 0; i < result.size(); ++i)
       assert(fabs(result[i] - result_log_transform[i]) < 0.00001);
    sum = 0;
    for (const auto &r : result)
        sum += r;
    assert(fabs(sum - 33.4666) < 0.0001);

    //
    NormalizeVisitor<double, unsigned long, 64> norm_root_transform {
        normalization_type::root_transform
    };
    StlVecType<double>                          result_root_transform = {
        1.11108, 1.49482, 1.79847, 2.05779, 2.2879, 1.73205, 0.99995, 3.16228,
        2.06155, 0.0948683, 2.82843, 1.4907, 1.82573, 3.94968, 3.31662,
        2.29129, 1.00449, 1.45293, 3, 1.79505, 2.08166, 3.4641, 2.5, 1.41739,
        1.7638, 3.16228, 2.0548, 2.30939
    };

    result = df.single_act_visit<double>("dbl_col",
                                         norm_root_transform).get_result();
    for (size_t i = 0; i < result.size(); ++i)
       assert(fabs(result[i] - result_root_transform[i]) < 0.00001);
    sum = 0;
    for (const auto &r : result)
        sum += r;
    assert(fabs(sum - 58.5091) < 0.0001);

    // Now do Standardize testing
    //
    StandardizeVisitor<double, unsigned long, 64>   stand_v;
    StlVecType<double>                              stand_result = {
        -1.00542, -0.744444, -0.48347, -0.222497, 0.0384758, -0.544669,
        -1.06664, 1.28214, -0.218452, -1.32524, 0.760197, -0.747654, -0.457686,
        2.74359, 1.54312, 0.0425209, -1.06427, -0.776674, 1.02117, -0.48668,
        -0.196713, 1.80409, 0.303494, -0.803293, -0.515701, 1.28214, -0.225707,
        0.06426
    };

    result = df.single_act_visit<double>("dbl_col", stand_v).get_result();
    for (size_t i = 0; i < result.size(); ++i)
       assert(fabs(result[i] - stand_result[i]) < 0.00001);

    // Now multidimensional data
    //
    RandGenParams<double>   p;

    p.seed = 123;
    p.min_value = -20.0;
    p.max_value = 20.0;

    using col_t = std::array<double, 3>;

    const auto          rand_vec =
        gen_uniform_real_dist<double, 64>(df.get_index().size() * 3, p);
    StlVecType<col_t>   multi_dimen_col(df.get_index().size());

    for (std::size_t i { 0 }, j { 0 }; j < rand_vec.size(); ++i)  {
        multi_dimen_col[i][0] = rand_vec[j++];
        multi_dimen_col[i][1] = rand_vec[j++];
        multi_dimen_col[i][2] = rand_vec[j++];
    }
    df.load_column<col_t>("multi_dimen_col", std::move(multi_dimen_col));

    NormalizeVisitor<col_t, unsigned long, 64> md_norm1 {
        normalization_type::min_max
    };

    df.single_act_visit<col_t>("multi_dimen_col", md_norm1);
    assert(md_norm1.get_result().size() == 28);
    assert(std::fabs(md_norm1.get_result()[0][1] - 0.582342) < 0.000001);
    assert(std::fabs(md_norm1.get_result()[9][2] - 1.0) < 0.00001);
    assert(std::fabs(md_norm1.get_result()[9][1] - 0.0) < 0.00001);
    assert(std::fabs(md_norm1.get_result()[22][2] - 0.363817) < 0.00001);
    assert(std::fabs(md_norm1.get_result()[27][2] - 0.650224) < 0.000001);

    NormalizeVisitor<col_t, unsigned long, 64> md_norm2 {
        normalization_type::z_score
    };

    df.single_act_visit<col_t>("multi_dimen_col", md_norm2);
    assert(md_norm2.get_result().size() == 28);
    assert(std::fabs(md_norm2.get_result()[0][1] - 0.155929) < 0.00001);
    assert(std::fabs(md_norm2.get_result()[9][2] - 1.510335) < 0.00001);
    assert(std::fabs(md_norm2.get_result()[9][1] - -1.712407) < 0.00001);
    assert(std::fabs(md_norm2.get_result()[22][2] - -0.432104) < 0.00001);
    assert(std::fabs(md_norm2.get_result()[27][2] - 0.442374) < 0.00001);

    NormalizeVisitor<col_t, unsigned long, 64> md_norm3 {
        normalization_type::unit_length
    };

    df.single_act_visit<col_t>("multi_dimen_col", md_norm3);
    assert(md_norm3.get_result().size() == 28);
    assert(std::fabs(md_norm3.get_result()[0][1] - 0.116694) < 0.000001);
    assert(std::fabs(md_norm3.get_result()[9][2] - 0.630255) < 0.000001);
    assert(std::fabs(md_norm3.get_result()[9][1] - -0.713796) < 0.000001);
    assert(std::fabs(md_norm3.get_result()[22][2] - -0.253627) < 0.000001);
    assert(std::fabs(md_norm3.get_result()[27][2] - 0.374604) < 0.000001);

    NormalizeVisitor<col_t, unsigned long, 64> md_norm4 {
        normalization_type::flat_vector
    };

    df.single_act_visit<col_t>("multi_dimen_col", md_norm4);
    assert(md_norm4.get_result().size() == 28);
    assert(std::fabs(md_norm4.get_result()[0][1] - 0.021617) < 0.000001);
    assert(std::fabs(md_norm4.get_result()[9][2] - 0.170005) < 0.000001);
    assert(std::fabs(md_norm4.get_result()[9][1] - -0.19254) < 0.00001);
    assert(std::fabs(md_norm4.get_result()[22][2] - -0.059508) < 0.000001);
    assert(std::fabs(md_norm4.get_result()[27][2] - 0.043818) < 0.000001);

    StandardizeVisitor<col_t, unsigned long, 64>   md_stand;

    df.single_act_visit<col_t>("multi_dimen_col", md_stand);

    const auto  &md_stand_res { md_stand.get_result() };

    assert(md_stand_res.rows() == 28);
    assert(md_stand_res.cols() == 3);
    assert(std::fabs(md_stand_res(0, 0) - -0.72837) < 0.00001);
    assert(std::fabs(md_stand_res(10, 1) - 1.15779) < 0.00001);
    assert(std::fabs(md_stand_res(27, 2) - 0.44237) < 0.00001);
}

// -----------------------------------------------------------------------------

static void test_HampelFilterVisitor()  {

    std::cout << "\nTesting HampelFilterVisitor{  } ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19,
          20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, };
    StlVecType<double>         d1 =
        { 2.5, 2.45, -1.65, -0.1, -1.1, 1.87, 0.98,
          0.34, 1.56, -12.34, 2.3, -0.34, -1.9, 0.387,
          0.123, 1.06, -0.65, 2.03, 0.4, -1.0, 0.59,
          0.125, 1.9, -0.68, 2.0045, 50.8, -1.0, 0.78,
          0.48, 1.99, -0.97, 1.03, 8.678, -1.4, 1.59, };
    MyDataFrame                df;

    df.load_data(std::move(idx), std::make_pair("dbl_col", d1));

    hamf_v<double, unsigned long, 64>   hf_v1(7, hampel_type::mean, 2);
    const auto                          &result1 =
        df.single_act_visit<double>("dbl_col", hf_v1).get_result();
    const StlVecType<std::size_t>       compare1 = { 9, 25 };

    assert(result1 == compare1);

    hamf_v<double, unsigned long, 64>   hf_v2(6, hampel_type::median, 2);
    const auto                          &result2 =
        df.single_act_visit<double>("dbl_col", hf_v2).get_result();
    const StlVecType<std::size_t>       compare2 = { 9, 25, 32 };

    assert(result2 == compare2);
}

// -----------------------------------------------------------------------------

static void test_PolyFitVisitor()  {

    using MyDataFrame = StdDataFrame<unsigned long>;

    std::cout << "\nTesting PolyFitVisitor{  } ..." << std::endl;

    std::vector<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
        };
    MyDataFrame                 df;

    df.load_index(std::move(idx));
    df.load_column<double>("X1", { 1, 2, 3, 4, 5 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("Y1", { 6, 7, 8, 9, 3 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("X2", { 0.0, 1.0, 2.0, 3.0,  4.0,  5.0 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("Y2", { 0.0, 0.8, 0.9, 0.1, -0.8, -1.0 },
                           nan_policy::dont_pad_with_nans);

    PolyFitVisitor<double>  poly_v1 (2);
    PolyFitVisitor<double>  poly_v12 (
        2,
        [](const unsigned int &, std::size_t i) -> double {
            const std::array<double, 5> weights = { 0.1, 0.8, 0.3, 0.5, 0.2 };

            return (weights[i]);
        });
    auto                    result1 =
        df.single_act_visit<double, double>("X1", "Y1", poly_v1).get_result();
    auto                    result12 =
        df.single_act_visit<double, double>("X1", "Y1", poly_v12).get_result();
    auto                    actual1 = std::vector<double> { 0.8, 5.6, -1 };
    auto                    actual1_y =
        std::vector<double>{ 5.4, 8, 8.6, 7.2, 3.8 };
    auto                    actual12 =
        std::vector<double>{ -1.97994, 6.99713, -1.14327 };

    assert(std::fabs(poly_v1.get_residual() - 5.6) < 0.00001);
    for (size_t i = 0; i < result1.size(); ++i)
       assert(fabs(result1[i] - actual1[i]) < 0.00001);
    for (size_t i = 0; i < poly_v1.get_y_fits().size(); ++i)
       assert(fabs(poly_v1.get_y_fits()[i] - actual1_y[i]) < 0.01);

    assert(std::fabs(poly_v12.get_residual() - 0.70981) < 0.00001);
    for (size_t i = 0; i < result12.size(); ++i)
       assert(fabs(result12[i] - actual12[i]) < 0.00001);

    PolyFitVisitor<double>  poly_v2 (3);
    auto                    result2 =
        df.single_act_visit<double, double>("X2", "Y2", poly_v2).get_result();
    auto                    actual2 =
        std::vector<double> { -0.0396825, 1.69312, -0.813492, 0.087037 };

    for (size_t i = 0; i < result2.size(); ++i)
       assert(fabs(result2[i] - actual2[i]) < 0.00001);

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 2 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    std::vector<ary_col_t>  ary_md_x  {
        { 0.0, 0.0 }, { 1.0, 0.0 }, { 0.0, 1.0 }, { 1.0, 1.0 }, { 2.0, 0.0 },
        { 0.0, 2.0 }, { 2.0, 2.0 }, { 1.0, 2.0 }, { 2.0, 1.0 }, { 1.5, 1.5 },
    };
    std::vector<vec_col_t>  vec_md_x  {
        { 0.0, 0.0 }, { 1.0, 0.0 }, { 0.0, 1.0 }, { 1.0, 1.0 }, { 2.0, 0.0 },
        { 0.0, 2.0 }, { 2.0, 2.0 }, { 1.0, 2.0 }, { 2.0, 1.0 }, { 1.5, 1.5 },
    };

    df.load_column<ary_col_t>("ARY MD X", std::move(ary_md_x),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC MD X", std::move(vec_md_x),
                              nan_policy::dont_pad_with_nans);

    auto    ground_truth =
        [](const ary_col_t &x) -> double  {
            return (1.0 +
                    3.0 * (x[0] + x[1]) +
                    2.0 * (x[0] * x[0] + x[1] * x[1]));
        };

    std::vector<double> md_y;
    const auto          &md_x_col = df.get_column<ary_col_t>("ARY MD X");

    md_y.reserve(md_x_col.size());
    for (const auto &x : md_x_col)
        md_y.push_back(ground_truth(x));
    df.load_column<double>("MD Y", std::move(md_y),
                           nan_policy::dont_pad_with_nans);

    PolyFitVisitor<ary_col_t>   ary_poly { 2 };
    PolyFitVisitor<vec_col_t>   vec_poly { 2 };

    df.single_act_visit<ary_col_t, double>("ARY MD X", "MD Y", ary_poly);
    df.single_act_visit<vec_col_t, double>("VEC MD X", "MD Y", vec_poly);

    assert(ary_poly.get_result().size() == 6);
    assert(vec_poly.get_result().size() == 6);
    assert(std::fabs(ary_poly.get_result()[0] - 1.0) < 0.0001);
    assert(std::fabs(ary_poly.get_result()[1] - 3.0) < 0.0001);
    assert(std::fabs(ary_poly.get_result()[2] - 3.0) < 0.0001);
    assert(std::fabs(ary_poly.get_result()[3] - 2.0) < 0.0001);
    assert(std::fabs(ary_poly.get_result()[4] - 0.0) < 0.0001);
    assert(std::fabs(ary_poly.get_result()[5] - 2.0) < 0.0001);
    assert(std::fabs(vec_poly.get_result()[0] - 1.0) < 0.0001);
    assert(std::fabs(vec_poly.get_result()[1] - 3.0) < 0.0001);
    assert(std::fabs(vec_poly.get_result()[2] - 3.0) < 0.0001);
    assert(std::fabs(vec_poly.get_result()[3] - 2.0) < 0.0001);
    assert(std::fabs(vec_poly.get_result()[4] - 0.0) < 0.0001);
    assert(std::fabs(vec_poly.get_result()[5] - 2.0) < 0.0001);

    assert(ary_poly.get_y_fits().size() == md_x_col.size());
    assert(vec_poly.get_y_fits().size() == md_x_col.size());
    assert(std::fabs(ary_poly.get_y_fits()[0] - 1.0)  < 0.0001);
    assert(std::fabs(ary_poly.get_y_fits()[5] - 15.0) < 0.0001);
    assert(std::fabs(ary_poly.get_y_fits()[9] - 19.0) < 0.0001);
    assert(std::fabs(vec_poly.get_y_fits()[0] - 1.0)  < 0.0001);
    assert(std::fabs(vec_poly.get_y_fits()[5] - 15.0) < 0.0001);
    assert(std::fabs(vec_poly.get_y_fits()[9] - 19.0) < 0.0001);

    assert(ary_poly.get_residual() < 1.0e-20);
    assert(vec_poly.get_residual() < 1.0e-20);
}

// -----------------------------------------------------------------------------

static void test_HurstExponentVisitor()  {

    std::cout << "\nTesting HurstExponentVisitor{ } ..." << std::endl;

    RandGenParams<double>   p;

    p.seed = 123;
    p.min_value = 0;
    p.max_value = 30;

    StlVecType<double> d1 = gen_uniform_real_dist<double, 64>(1024, p);
    StlVecType<double> d2 =
        { 0.04, 0.02, 0.05, 0.08, 0.02, -0.17, 0.05, 0.0 };
    StlVecType<double> d3 =
        { 0.04, 0.05, 0.055, 0.06, 0.061, 0.072, 0.073, 0.8 };

    MyDataFrame df;

    df.load_index(MyDataFrame::gen_sequence_index(0, 1024, 1));
    df.load_column("d1_col", std::move(d1), nan_policy::dont_pad_with_nans);
    df.load_column("d2_col", std::move(d2), nan_policy::dont_pad_with_nans);
    df.load_column("d3_col", std::move(d3), nan_policy::dont_pad_with_nans);

    HurstExponentVisitor<double, unsigned long, 64>    he_v1 ({ 1, 2, 4 });
    auto                            result1 =
        df.single_act_visit<double>("d2_col", he_v1).get_result();

    assert(result1 - 0.865926 < 0.00001);

    HurstExponentVisitor<double, unsigned long, 64>    he_v2 (
        { 1, 2, 4, 5, 6, 7 });
    auto                            result2 =
        df.single_act_visit<double>("d1_col", he_v2).get_result();

    assert(result2 - 0.487977 < 0.00001);

    HurstExponentVisitor<double, unsigned long, 64>    he_v3 ({ 1, 2, 4 });
    auto                            result3 =
        df.single_act_visit<double>("d3_col", he_v3, true).get_result();

    assert(result3 - 0.903057 < 0.00001);
}

// -----------------------------------------------------------------------------

static void test_LogFitVisitor()  {

    using MyDataFrame = StdDataFrame<unsigned long>;

    std::cout << "\nTesting LogFitVisitor{  } ..." << std::endl;

    std::vector<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
        };
    MyDataFrame                 df;

    df.load_index(std::move(idx));
    df.load_column<double>("X1", { 1, 2, 3, 4, 5 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("Y1", { 6, 7, 8, 9, 3 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("X2", { 1, 2, 4, 6, 8 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("Y2", { 1, 3, 4, 5, 6 },
                           nan_policy::dont_pad_with_nans);

    LogFitVisitor<double>   log_v1;
    auto                    result1 =
        df.single_act_visit<double, double>("X1", "Y1", log_v1).get_result();
    auto                    actual1 =
        std::vector<double> { 6.98618, -0.403317 };
    auto                    actual1_y =
        std::vector<double> { 6.98618, 6.70662, 6.54309, 6.42706, 6.33706 };

    assert(std::fabs(log_v1.get_residual() - 20.9372) < 0.0001);
    for (size_t i = 0; i < result1.size(); ++i)
       assert(fabs(result1[i] - actual1[i]) < 0.00001);
    for (size_t i = 0; i < log_v1.get_y_fits().size(); ++i)
       assert(fabs(log_v1.get_y_fits()[i] - actual1_y[i]) < 0.01);

    LogFitVisitor<double>   log_v2;
    auto                    result2 =
        df.single_act_visit<double, double>("X2", "Y2", log_v2).get_result();
    auto                    actual2 = std::vector<double> { 1.11199, 2.25859 };

    assert(std::fabs(log_v2.get_residual() - 0.237476) < 0.00001);
    for (size_t i = 0; i < result2.size(); ++i)
       assert(fabs(result2[i] - actual2[i]) < 0.00001);

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 2 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    std::vector<ary_col_t>  ary_md_x  {
        { 1.0, 2.0 }, { 2.0, 3.0 }, { 3.0, 5.0 }, { 4.0, 1.5 }, { 5.0, 4.0 },
        { 6.0, 2.5 }, { 7.0, 6.0 }, { 8.0, 3.5 }, { 9.0, 7.0 }, { 10.0, 8.0 }
    };
    std::vector<vec_col_t>  vec_md_x  {
        { 1.0, 2.0 }, { 2.0, 3.0 }, { 3.0, 5.0 }, { 4.0, 1.5 }, { 5.0, 4.0 },
        { 6.0, 2.5 }, { 7.0, 6.0 }, { 8.0, 3.5 }, { 9.0, 7.0 }, { 10.0, 8.0 }
    };

    df.load_column<ary_col_t>("ARY MD X", std::move(ary_md_x),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC MD X", std::move(vec_md_x),
                              nan_policy::dont_pad_with_nans);

    auto    ground_truth =
        [](const ary_col_t &x) -> double  {
            return (3.0 * std::log(x[0]) + 1.5 * std::log(x[1]) + 2.0);
        };

    std::vector<double> md_y;
    const auto          &md_x_col = df.get_column<ary_col_t>("ARY MD X");

    md_y.reserve(md_x_col.size());
    for (const auto &x : md_x_col)
        md_y.push_back(ground_truth(x));
    df.load_column<double>("MD Y", std::move(md_y),
                           nan_policy::dont_pad_with_nans);

    auto                        w_func {
        [](const unsigned long &, std::size_t) -> double  { return (1); }
    };
    LogFitVisitor<ary_col_t>    ary_log { w_func, 2 };
    LogFitVisitor<vec_col_t>    vec_log { w_func, 2 };

    df.single_act_visit<ary_col_t, double>("ARY MD X", "MD Y", ary_log);
    df.single_act_visit<vec_col_t, double>("VEC MD X", "MD Y", vec_log);

    assert(ary_log.get_result().size() == 6);
    assert(vec_log.get_result().size() == 6);
    assert(std::fabs(ary_log.get_result()[0] - 2.0) < 0.01);
    assert(std::fabs(ary_log.get_result()[2] - 3.0) < 0.01);
    assert(ary_log.get_result()[5] < 1.0e-12);
    assert(std::fabs(vec_log.get_result()[0] - 2.0) < 0.00001);
    assert(std::fabs(vec_log.get_result()[2] - 3.0) < 0.000001);
    assert(vec_log.get_result()[5] < 1.0e-12);

    assert(ary_log.get_y_fits().size() == md_x_col.size());
    assert(vec_log.get_y_fits().size() == md_x_col.size());
    assert(std::fabs(ary_log.get_y_fits()[0] - 3.03972) < 0.00001);
    assert(std::fabs(ary_log.get_y_fits()[5] - 8.74971) < 0.00001);
    assert(std::fabs(ary_log.get_y_fits()[9] - 12.0269) < 0.0001);
    assert(std::fabs(vec_log.get_y_fits()[0] - 3.03972) < 0.00001);
    assert(std::fabs(vec_log.get_y_fits()[5] - 8.74971) < 0.00001);
    assert(std::fabs(vec_log.get_y_fits()[9] - 12.0269) < 0.0001);

    assert(ary_log.get_residual() < 1.0e-22);
    assert(ary_log.get_residual() < 1.0e-22);
    assert(std::fabs(ary_log.get_slope() - 1.5) < 0.01);
}

// -----------------------------------------------------------------------------

static void test_ExponentialFitVisitor()  {

    std::cout << "\nTesting ExponentialFitVisitor{  } ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
        };
    MyDataFrame                 df;

    df.load_index(std::move(idx));
    df.load_column<double>("X1",
                           { 1, 2, 3, 4, 5 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("Y1",
                           { 6, 7, 8, 9, 3 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("X2",
                           { 1, 2, 4, 6, 8 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("Y2",
                           { 1, 3, 4, 5, 6 },
                           nan_policy::dont_pad_with_nans);

    ExponentialFitVisitor<double, unsigned long, 64>   exp_v1;
    auto                            result1 =
        df.single_act_visit<double, double>("X1", "Y1", exp_v1).get_result();
    auto                            actual1 =
        StlVecType<double> { 7.7647, 6.9316, 6.1879, 5.5239, 4.93126 };

    assert(std::fabs(exp_v1.get_residual() - 22.2154) < 0.0001);
    for (size_t i = 0; i < result1.size(); ++i)
        assert(fabs(result1[i] - actual1[i]) < 0.0001);

    efit_v<double, unsigned long, 64>  exp_v2;
    auto            result2 =
        df.single_act_visit<double, double>("X2", "Y2", exp_v2).get_result();
    auto            actual2 =
        StlVecType<double> { 1.63751, 2.02776, 3.10952, 4.76833, 7.31206 };

    assert(std::fabs(exp_v2.get_residual() - 3.919765) < 0.00001);
    for (size_t i = 0; i < result2.size(); ++i)
        assert(fabs(result2[i] - actual2[i]) < 0.0001);
}

// -----------------------------------------------------------------------------

static void test_PowerFitVisitor()  {

    using MyDataFrame = StdDataFrame<unsigned long>;

    std::cout << "\nTesting PowerFitVisitor{  } ..." << std::endl;

    std::vector<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
        };
    MyDataFrame                 df;

    df.load_index(std::move(idx));
    df.load_column<double>("X1", { 1, 2, 3, 4, 5, 6 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("Y1", { 2.98, 7.26, 11.75, 22.72, 27.20, 38.57 },
                           nan_policy::dont_pad_with_nans);

    PowerFitVisitor<double> pow_v;

    df.single_act_visit<double, double>("X1", "Y1", pow_v);
    assert(std::fabs(pow_v.get_residual() - 13.4058) < 0.0001);
    assert(std::fabs(pow_v.get_slope() - 1.4332) < 0.0001);
    assert(std::fabs(pow_v.get_intercept() - 1.0313) < 0.0001);

    const auto  actual = std::vector<double> {
        2.8047, 7.5739, 13.5423, 20.4527, 28.1605, 36.5697
    };

    for (size_t i = 0; i < pow_v.get_result().size(); ++i)
        assert(fabs(pow_v.get_result()[i] - actual[i]) < 0.0001);

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    std::vector<ary_col_t>  ary_md_x  {
        { 1.0, 2.0, 3.0 }, { 2.0, 3.0, 1.5 }, { 3.0, 1.0, 4.0 },
        { 4.0, 2.5, 2.0 }, { 1.5, 4.0, 1.0 }, { 5.0, 1.5, 3.5 },
        { 2.5, 3.5, 2.5 }, { 3.5, 2.0, 1.0 }, { 1.0, 5.0, 4.5 },
        { 4.5, 3.0, 2.0 },
    };
    std::vector<vec_col_t>  vec_md_x  {
        { 1.0, 2.0, 3.0 }, { 2.0, 3.0, 1.5 }, { 3.0, 1.0, 4.0 },
        { 4.0, 2.5, 2.0 }, { 1.5, 4.0, 1.0 }, { 5.0, 1.5, 3.5 },
        { 2.5, 3.5, 2.5 }, { 3.5, 2.0, 1.0 }, { 1.0, 5.0, 4.5 },
        { 4.5, 3.0, 2.0 },
    };

    df.load_column<ary_col_t>("ARY MD X", std::move(ary_md_x),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC MD X", std::move(vec_md_x),
                              nan_policy::dont_pad_with_nans);

    std::vector<double> ground_truth {
        2.0 * std::pow(1.0,1.5) * std::pow(2.0,0.8) * std::pow(3.0,0.5) + 0.05,
        2.0 * std::pow(2.0,1.5) * std::pow(3.0,0.8) * std::pow(1.5,0.5) - 0.08,
        2.0 * std::pow(3.0,1.5) * std::pow(1.0,0.8) * std::pow(4.0,0.5) + 0.03,
        2.0 * std::pow(4.0,1.5) * std::pow(2.5,0.8) * std::pow(2.0,0.5) - 0.06,
        2.0 * std::pow(1.5,1.5) * std::pow(4.0,0.8) * std::pow(1.0,0.5) + 0.02,
        2.0 * std::pow(5.0,1.5) * std::pow(1.5,0.8) * std::pow(3.5,0.5) - 0.10,
        2.0 * std::pow(2.5,1.5) * std::pow(3.5,0.8) * std::pow(2.5,0.5) + 0.07,
        2.0 * std::pow(3.5,1.5) * std::pow(2.0,0.8) * std::pow(1.0,0.5) - 0.04,
        2.0 * std::pow(1.0,1.5) * std::pow(5.0,0.8) * std::pow(4.5,0.5) + 0.01,
        2.0 * std::pow(4.5,1.5) * std::pow(3.0,0.8) * std::pow(2.0,0.5) - 0.09,
    };

    df.load_column<double>("MD Y", std::move(ground_truth),
                           nan_policy::dont_pad_with_nans);

    PowerFitVisitor<ary_col_t>  ary_pow;
    PowerFitVisitor<vec_col_t>  vec_pow;

    df.single_act_visit<ary_col_t, double>("ARY MD X", "MD Y", ary_pow);
    df.single_act_visit<vec_col_t, double>("VEC MD X", "MD Y", vec_pow);

    // Y-Fits
    //
    assert(ary_pow.get_result().size() == 10);
    assert(vec_pow.get_result().size() == 10);
    assert(std::fabs(ary_pow.get_result()[0] - 6.062) < 0.001);
    assert(std::fabs(ary_pow.get_result()[5] - 57.8006) < 0.0001);
    assert(std::fabs(ary_pow.get_result()[9] - 64.829) < 0.001);
    assert(std::fabs(vec_pow.get_result()[0] - 6.062) < 0.001);
    assert(std::fabs(vec_pow.get_result()[5] - 57.8006) < 0.0001);
    assert(std::fabs(vec_pow.get_result()[9] - 64.829) < 0.001);

    assert(ary_pow.get_slope().size() == 3);
    assert(vec_pow.get_slope().size() == 3);
    assert(std::fabs(ary_pow.get_slope()[0] - 1.49562) < 0.00001);
    assert(std::fabs(ary_pow.get_slope()[2] - 0.50078) < 0.00001);
    assert(std::fabs(vec_pow.get_slope()[0] - 1.49562) < 0.00001);
    assert(std::fabs(vec_pow.get_slope()[2] - 0.50078) < 0.00001);

    assert(std::fabs(ary_pow.get_residual() - 0.0312596) < 0.0000001);
    assert(std::fabs(ary_pow.get_intercept() - 0.699298) < 0.000001);
}

// -----------------------------------------------------------------------------

static void test_QuadraticFitVisitor()  {

    using MyDataFrame = StdDataFrame<unsigned long>;

    std::cout << "\nTesting QuadraticFitVisitor{  } ..." << std::endl;

    std::vector<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
        };
    MyDataFrame                 df;

    df.load_index(std::move(idx));
    df.load_column<double>("X1", { 10, 15, 20, 24, 30, 34, 40, 45, 48, 50, 58 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("Y1", { 115.6, 157.2, 189.2, 220.8, 253.8, 269.2,
                                   284.8, 285, 277.4, 269.2, 244.2 },
                           nan_policy::dont_pad_with_nans);

    QuadraticFitVisitor<double, unsigned long, 64>  qud_v;

    df.single_act_visit<double, double>("X1", "Y1", qud_v);
    assert(std::fabs(qud_v.get_residual() - 188.2975) < 0.0001);
    assert(std::fabs(qud_v.get_slope() - -0.1561) < 0.0001);
    assert(std::fabs(qud_v.get_intercept() - 13.4522) < 0.0001);
    assert(std::fabs(qud_v.get_constant() - -9.0735) < 0.0001);

    const auto  actual = std::vector<double> {
        109.8382, 157.5867, 197.5302, 223.8654, 254.0023, 267.8496, 279.2546,
        280.1733, 276.9781, 273.287, 246.0347
    };

    for (size_t i = 0; i < qud_v.get_result().size(); ++i)
        assert(fabs(qud_v.get_result()[i] - actual[i]) < 0.0001);

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    std::vector<ary_col_t>  ary_md_x  {
        { 0.0,  0.0,  0.0 }, { 1.0,  0.0,  0.0 }, { 0.0,  1.0,  0.0 },
        { 0.0,  0.0,  1.0 }, {-1.0,  1.0,  0.0 }, { 1.0, -1.0,  1.0 },
        { 2.0,  1.0, -1.0 }, {-1.0, -1.0,  2.0 }, { 1.0,  2.0,  1.0 },
        { 2.0, -1.0,  2.0 }
    };
    std::vector<vec_col_t>  vec_md_x  {
        { 0.0,  0.0,  0.0 }, { 1.0,  0.0,  0.0 }, { 0.0,  1.0,  0.0 },
        { 0.0,  0.0,  1.0 }, {-1.0,  1.0,  0.0 }, { 1.0, -1.0,  1.0 },
        { 2.0,  1.0, -1.0 }, {-1.0, -1.0,  2.0 }, { 1.0,  2.0,  1.0 },
        { 2.0, -1.0,  2.0 }
    };

    df.load_column<ary_col_t>("ARY MD X", std::move(ary_md_x),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC MD X", std::move(vec_md_x),
                              nan_policy::dont_pad_with_nans);

    // True model: y = 2 + x0 - x1 + 2*x2 + x0^2 + 2*x0*x1 + 3*x1^2 - x2^2
    // (x0*x2 and x1*x2 terms are intentionally absent → coeffs should be ~0)
    //
    auto                ground_truth =
        [](double x0, double x1, double x2) {
            return (2.0 + x0 - x1 +
                    2.0 * x2 +
                    x0 * x0 +
                    2.0 * x0 * x1 +
                    3.0 * x1 * x1 -
                    x2 * x2);
        };
    std::vector<double> md_y;
    const auto          &md_x_col = df.get_column<ary_col_t>("ARY MD X");

    md_y.reserve(md_x_col.size());
    for (const auto &p : md_x_col)
        md_y.push_back(ground_truth(p[0], p[1], p[2]));
    df.load_column<double>("MD Y", std::move(md_y),
                           nan_policy::dont_pad_with_nans);

    QuadraticFitVisitor<ary_col_t>  ary_qud;
    QuadraticFitVisitor<vec_col_t>  vec_qud;

    df.single_act_visit<ary_col_t, double>("ARY MD X", "MD Y", ary_qud);
    df.single_act_visit<vec_col_t, double>("VEC MD X", "MD Y", vec_qud);

    // Y-Fits
    //
    assert(ary_qud.get_result().size() == 10);
    assert(vec_qud.get_result().size() == 10);
    assert(std::fabs(ary_qud.get_result()[0] - 2.0) < 0.01);
    assert(std::fabs(ary_qud.get_result()[5] - 7.0) < 0.01);
    assert(std::fabs(ary_qud.get_result()[9] - 8.0) < 0.01);
    assert(std::fabs(vec_qud.get_result()[0] - 2.0) < 0.01);
    assert(std::fabs(vec_qud.get_result()[5] - 7.0) < 0.01);
    assert(std::fabs(vec_qud.get_result()[9] - 8.0) < 0.01);

    assert(ary_qud.get_coeffs().size() == 10);
    assert(vec_qud.get_coeffs().size() == 10);
    assert(std::fabs(ary_qud.get_coeffs()[0] - 2.0) < 0.01);
    assert(std::fabs(ary_qud.get_coeffs()[5] - -9.09495e-13) < 0.0000000001);
    assert(std::fabs(ary_qud.get_coeffs()[9] - 1.0) < 0.01);
    assert(std::fabs(vec_qud.get_coeffs()[0] - 2.0) < 0.01);
    assert(std::fabs(vec_qud.get_coeffs()[5] - -9.09495e-13) < 0.0000000001);
    assert(std::fabs(vec_qud.get_coeffs()[9] - 1.0) < 0.01);

    assert(ary_qud.get_residual() < 1.0e-21);
    assert(vec_qud.get_residual() < 1.0e-21);
}

// -----------------------------------------------------------------------------

static void test_LinearFitVisitor()  {

    using MyDataFrame = StdDataFrame<unsigned long>;

    std::cout << "\nTesting LinearFitVisitor{  } ..." << std::endl;

    std::vector<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
        };
    MyDataFrame                 df;

    df.load_index(std::move(idx));
    df.load_column<double>("X1", { 1, 2, 3, 4, 5 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("Y1", { 6, 7, 8, 9, 3 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("X2", { 1, 2, 4, 6, 8 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("Y2", { 1, 3, 4, 5, 6 },
                           nan_policy::dont_pad_with_nans);

    LinearFitVisitor<double>    lin_v1;
    auto                        &result1 =
        df.single_act_visit<double, double>("X1", "Y1", lin_v1).get_result();
    const auto                  actual1 =
        std::vector<double> { 7.4, 7, 6.6, 6.2, 5.8 };

    assert(std::fabs(lin_v1.get_residual() - 19.6) < 0.01);
    for (size_t i = 0; i < result1.size(); ++i)
        assert(fabs(result1[i] - actual1[i]) < 0.0001);

    linfit_v<double>    lin_v2;
    auto                result2 =
        df.single_act_visit<double, double>("X2", "Y2", lin_v2).get_result();
    auto                actual2 =
        std::vector<double> { 1.73171, 2.37805, 3.67073, 4.96341, 6.2561 };

    assert(std::fabs(lin_v2.get_residual() - 1.097561) < 0.00001);
    for (size_t i = 0; i < result2.size(); ++i)
        assert(fabs(result2[i] - actual2[i]) < 0.0001);

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 2 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    std::vector<ary_col_t>  ary_md_x  {
        { 1.0, 2.0 }, { 2.0, 1.0 }, { 3.0, 3.0 }, { 4.0, 0.5 }, { 1.5, 2.5 },
        { 5.0, 1.5 }, { 2.5, 4.0 }, { 3.5, 0.0 }, { 0.5, 3.5 }, { 4.5, 2.0 }
    };
    std::vector<vec_col_t>  vec_md_x  {
        { 1.0, 2.0 }, { 2.0, 1.0 }, { 3.0, 3.0 }, { 4.0, 0.5 }, { 1.5, 2.5 },
        { 5.0, 1.5 }, { 2.5, 4.0 }, { 3.5, 0.0 }, { 0.5, 3.5 }, { 4.5, 2.0 }
    };

    df.load_column<ary_col_t>("ARY MD X", std::move(ary_md_x),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC MD X", std::move(vec_md_x),
                              nan_policy::dont_pad_with_nans);

    std::vector<double> ground_truth {
        0.5,   // 3 + 1.5(1.0) - 2.0(2.0)
        4.0,   // 3 + 1.5(2.0) - 2.0(1.0)
        1.5,   // 3 + 1.5(3.0) - 2.0(3.0)
        8.0,   // 3 + 1.5(4.0) - 2.0(0.5)
        0.25,  // 3 + 1.5(1.5) - 2.0(2.5)
        7.5,   // 3 + 1.5(5.0) - 2.0(1.5)
       -1.25,  // 3 + 1.5(2.5) - 2.0(4.0)
        8.25,  // 3 + 1.5(3.5) - 2.0(0.0)
       -3.25,  // 3 + 1.5(0.5) - 2.0(3.5)
        5.75,  // 3 + 1.5(4.5) - 2.0(2.0)
    };

    df.load_column<double>("MD Y", std::move(ground_truth),
                           nan_policy::dont_pad_with_nans);

    LinearFitVisitor<ary_col_t> ary_lin { false };
    LinearFitVisitor<vec_col_t> vec_lin;

    df.single_act_visit<ary_col_t, double>("ARY MD X", "MD Y", ary_lin);
    df.single_act_visit<vec_col_t, double>("VEC MD X", "MD Y", vec_lin);

    // Y-Fits
    //
    assert(ary_lin.get_result().size() == 10);
    assert(vec_lin.get_result().size() == 10);
    assert(std::fabs(ary_lin.get_result()[0] - 0.5) < 0.01);
    assert(std::fabs(ary_lin.get_result()[5] - 7.5) < 0.01);
    assert(std::fabs(ary_lin.get_result()[9] - 5.75) < 0.01);
    assert(std::fabs(vec_lin.get_result()[0] - 0.5) < 0.01);
    assert(std::fabs(vec_lin.get_result()[5] - 7.5) < 0.01);
    assert(std::fabs(vec_lin.get_result()[9] - 5.75) < 0.01);

    assert(ary_lin.get_slope().size() == dim);
    assert(vec_lin.get_slope().size() == dim);
    assert(std::fabs(ary_lin.get_slope()[0] - 1.5) < 0.01);
    assert(std::fabs(ary_lin.get_slope()[1] - -2.0) < 0.01);
    assert(std::fabs(vec_lin.get_slope()[0] - 1.5) < 0.01);
    assert(std::fabs(vec_lin.get_slope()[1] - -2.0) < 0.01);

    assert(ary_lin.get_residual() < 1.0e-27);
    assert(vec_lin.get_residual() < 1.0e-27);

    assert(std::fabs(ary_lin.get_intercept() - 3.0) < 0.01);
    assert(std::fabs(vec_lin.get_intercept() - 3.0) < 0.01);
}

// -----------------------------------------------------------------------------

static void test_CubicSplineFitVisitor()  {

    using MyDataFrame = StdDataFrame<unsigned long>;

    std::cout << "\nTesting CubicSplineFitVisitor{  } ..." << std::endl;

    std::vector<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
        };
    MyDataFrame                 df;

    df.load_index(std::move(idx));
    df.load_column<double>("X1", { 1, 2, 3, 4, 5 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("Y1", { 6, 7, 8, 9, 3 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("X2", { 1, 2, 4, 6, 8 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("Y2", { 1, 3, 4, 5, 6 },
                           nan_policy::dont_pad_with_nans);

    CubicSplineFitVisitor<double>   csp_v1;

    df.single_act_visit<double, double>("X1", "Y1", csp_v1);

    const auto  &result1 = csp_v1.get_result();
    const auto  &c_vec = csp_v1.get_c_vec();
    const auto  &d_vec = csp_v1.get_d_vec();

    assert(result1.size() == 4);
    assert(std::fabs(result1[0] - 1.125) < 0.001);
    assert(std::fabs(result1[3] - -2.25) < 0.001);

    assert(c_vec.size() == 5);
    assert(std::fabs(c_vec[0] - 0) < 0.001);
    assert(std::fabs(c_vec[2] - 1.5) < 0.001);
    assert(std::fabs(c_vec[4] - 0) < 0.001);

    assert(d_vec.size() == 4);
    assert(std::fabs(d_vec[0] - -0.125) < 0.001);
    assert(std::fabs(d_vec[3] - 1.875) < 0.001);

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3 };
    constexpr std::size_t   n { 10 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    std::vector<double>     x_col(n);
    std::vector<ary_col_t>  ary_y_col(n);
    std::vector<vec_col_t>  vec_y_col(n);

    for (std::size_t i { 0 }; i < n; ++i)  {
        x_col[i] = double(i) * (2.0 * M_PI / double(n - 1));
        ary_y_col[i] =
            { std::cos(x_col[i]), std::sin(x_col[i]), x_col[i] / 5.0 };
        vec_y_col[i] =
            { std::cos(x_col[i]), std::sin(x_col[i]), x_col[i] / 5.0 };
    }
    df.load_column<double>("MD X", std::move(x_col),
                           nan_policy::dont_pad_with_nans);
    df.load_column<ary_col_t>("ARY MD Y", std::move(ary_y_col),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC MD Y", std::move(vec_y_col),
                              nan_policy::dont_pad_with_nans);

    CubicSplineFitVisitor<ary_col_t>    ary_cpv;
    CubicSplineFitVisitor<vec_col_t>    vec_cpv;

    df.single_act_visit<double, ary_col_t>("MD X", "ARY MD Y", ary_cpv);
    df.single_act_visit<double, vec_col_t>("MD X", "VEC MD Y", vec_cpv);

    // B vector
    //
    assert(vec_cpv.get_result().size() == dim);
    for (const auto &vec : vec_cpv.get_result())
        assert(vec.size() == 9);
    assert(std::fabs(vec_cpv.get_result()[0][0] - -0.209847) < 0.000001);
    assert(std::fabs(vec_cpv.get_result()[1][7] - 0.173405) < 0.000001);
    assert(std::fabs(vec_cpv.get_result()[2][4] - 0.2) < 0.01);
    assert(ary_cpv.get_result().size() == dim);
    for (const auto &ary : ary_cpv.get_result())
        assert(ary.size() == 9);
    assert(std::fabs(ary_cpv.get_result()[0][0] - -0.209847) < 0.000001);
    assert(std::fabs(ary_cpv.get_result()[1][7] - 0.173405) < 0.000001);
    assert(std::fabs(ary_cpv.get_result()[2][4] - 0.2) < 0.01);

    assert(vec_cpv.get_c_vec().size() == dim);
    for (const auto &vec : vec_cpv.get_c_vec())
        assert(vec.size() == 10);
    assert(std::fabs(vec_cpv.get_c_vec()[0][1] - -0.538305) < 0.000001);
    assert(std::fabs(vec_cpv.get_c_vec()[1][7] - 0.51271) < 0.00001);
    assert(std::fabs(vec_cpv.get_c_vec()[2][4] - -1.58565e-16) < 0.00000001);
    assert(ary_cpv.get_c_vec().size() == dim);
    for (const auto &ary : ary_cpv.get_c_vec())
        assert(ary.size() == 10);
    assert(std::fabs(ary_cpv.get_c_vec()[0][1] - -0.538305) < 0.000001);
    assert(std::fabs(ary_cpv.get_c_vec()[1][7] - 0.51271) < 0.00001);
    assert(std::fabs(ary_cpv.get_c_vec()[2][4] - -1.58565e-16) < 0.00000001);

    assert(vec_cpv.get_d_vec().size() == dim);
    for (const auto &vec : vec_cpv.get_d_vec())
        assert(vec.size() == 9);
    assert(std::fabs(vec_cpv.get_d_vec()[0][0] - -0.257022) < 0.000001);
    assert(std::fabs(vec_cpv.get_d_vec()[1][7] - -0.085019) < 0.000001);
    assert(std::fabs(vec_cpv.get_c_vec()[2][4] - 1.80644e-16) < 0.00000001);
    assert(ary_cpv.get_d_vec().size() == dim);
    for (const auto &ary : ary_cpv.get_d_vec())
        assert(ary.size() == 9);
    assert(std::fabs(ary_cpv.get_d_vec()[0][0] - -0.257022) < 0.000001);
    assert(std::fabs(ary_cpv.get_d_vec()[1][7] - -0.085019) < 0.000001);
    assert(std::fabs(ary_cpv.get_c_vec()[2][4] - 1.80644e-16) < 0.00000001);
}

// -----------------------------------------------------------------------------

static void test_ExpoSmootherVisitor()  {

    std::cout << "\nTesting ExpoSmootherVisitor{  } ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
        };
    StlVecType<double>         d1 =
        { 2.5, 2.45, -1.65, -0.1, -1.1, 1.87, 0.98, 0.34, 1.56, -12.34, 2.3,
          -0.34, -1.9, 0.387, 0.123, 1.06, -0.65, 2.03, 0.4, -1.0, 0.59, 0.125,
          1.9, -0.68, 2.0045, 50.8, -1.0, 0.78, 0.48, 1.99, -0.97, 1.03, 8.678,
          -1.4, 1.59,
        };
    StlVecType<double>         d1_copy = d1;
    MyDataFrame                df;

    df.load_data(std::move(idx), std::make_pair("dbl_col", d1));

    MyDataFrame df2 = df;

    ExpoSmootherVisitor<double> es_v1(1);

    df.single_act_visit<double>("dbl_col", es_v1);

    const auto  &col1 = df.get_column<double>("dbl_col");
    auto        actual = StlVecType<double> {
        2.5, 2.5, 2.45, -1.65, -0.1, -1.1, 1.87, 0.98, 0.34, 1.56, -12.34, 2.3,
        -0.34, -1.9, 0.387, 0.123, 1.06, -0.65, 2.03, 0.4, -1, 0.59, 0.125,
        1.9, -0.68, 2.0045, 50.8, -1, 0.78, 0.48, 1.99, -0.97, 1.03, 8.678,
        -1.4
    };

    for (size_t i = 0; i < col1.size(); ++i)
        assert((fabs(col1[i] - d1_copy[i]) < 0.00001) ||
               (fabs(col1[i] - actual[i]) < 0.0001));

    ExpoSmootherVisitor<double> es_v2(0.3);

    df.single_act_visit<double>("dbl_col", es_v2);

    auto    actual2 = StlVecType<double> {
        2.5, 2.485, 1.2445, 0.84115, 0.258805, 0.742163, 0.813514, 0.67146,
        0.938022, -3.04538, -1.44177, -1.11124, -1.34787, -0.827407, -0.542285,
        -0.0615993, -0.23812, 0.442316, 0.429621, 0.000734997, 0.177514,
        0.16176, 0.683232, 0.274262, 0.793334, 15.7953, 10.7567, 7.76371,
        5.5786, 4.50202, 2.86041, 2.31129, 4.2213, 2.53491, 2.25144
    };

    for (size_t i = 0; i < col1.size(); ++i)
        assert((std::fabs(col1[i] - actual2[i]) < 0.0001));

    df.get_column<double>("dbl_col") = d1_copy;

    ExpoSmootherVisitor<double> es_v3(0.8);

    df.single_act_visit<double>("dbl_col", es_v3);

    auto    actual3 = StlVecType<double> {
        2.5, 2.46, -0.828, -0.2456, -0.92912, 1.31018, 1.04604, 0.481207,
        1.34424, -9.60315, -0.0806303, -0.288126, -1.57763, -0.00592504,
        0.097215, 0.867443, -0.346511, 1.5547, 0.63094, -0.673812, 0.337238,
        0.167448, 1.55349, -0.233302, 1.55694, 40.9514, 7.39028, 2.10206,
        0.804411, 1.75288, -0.425424, 0.738915, 7.09018, 0.298037, 1.33161
    };

    for (size_t i = 0; i < col1.size(); ++i)
        assert((std::fabs(col1[i] - actual3[i]) < 0.0001));

    ExpoSmootherVisitor<double> es_v3_4 (0.8, 4);
    const auto                  &col21 = df2.get_column<double>("dbl_col");

    df2.single_act_visit<double>("dbl_col", es_v3_4);

    auto    actual4 = StlVecType<double> {
        2.5, 2.47952, 0.783776, 0.066976, -0.509741, 0.363199, 0.815194,
        0.687833, 1.00603, -4.38921, -2.79003, -1.28679, -1.28013, -0.639015,
        -0.190314, 0.396383, 0.0781416, 0.793802, 0.793116, 0.0362468, 0.10559,
        0.151083, 0.873655, 0.387457, 0.925997, 21.4832, 16.5657, 8.44511,
        3.6629, 2.21433, 0.738794, 0.585184, 3.91034, 2.43449, 1.67792
    };

    for (size_t i = 0; i < col21.size(); ++i)
        assert((std::fabs(col21[i] - actual4[i]) < 0.0001));

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    StlVecType<ary_col_t>   ary_col  {
        {   2.5,     2.45, -1.65  },
        {  -0.1,    -1.1,   1.87  },
        {   0.98,    0.34,  1.56  },
        { -12.34,    2.3,  -0.34  },
        {  -1.9,     0.387, 0.123 },
        {   1.06,   -0.65,  2.03  },
        {   0.4,    -1.0,   0.59  },
        {   0.125,   1.9,  -0.68  },
        {   2.0045, 50.8,  -1.0   },
        {   0.78,    0.48,  1.99  },
        {  -0.97,    1.03,  8.678 },
        {  -1.4,     1.59,  0.7   }
    };
    StlVecType<vec_col_t>   vec_col  {
        {   2.5,     2.45, -1.65  },
        {  -0.1,    -1.1,   1.87  },
        {   0.98,    0.34,  1.56  },
        { -12.34,    2.3,  -0.34  },
        {  -1.9,     0.387, 0.123 },
        {   1.06,   -0.65,  2.03  },
        {   0.4,    -1.0,   0.59  },
        {   0.125,   1.9,  -0.68  },
        {   2.0045, 50.8,  -1.0   },
        {   0.78,    0.48,  1.99  },
        {  -0.97,    1.03,  8.678 },
        {  -1.4,     1.59,  0.7   }
    };

    df2.load_column<ary_col_t>("ARY COL", std::move(ary_col),
                               nan_policy::dont_pad_with_nans);
    df2.load_column<vec_col_t>("VEC COL", std::move(vec_col),
                               nan_policy::dont_pad_with_nans);

    const ary_col_t                 ary_alfa = { 0.8, 0.8, 0.8 };
    ExpoSmootherVisitor<ary_col_t>  ary_es (ary_alfa, 4);
    const vec_col_t                 vec_alfa = { 0.8, 0.8, 0.8 };
    ExpoSmootherVisitor<vec_col_t>  vec_es (vec_alfa, 4);

    df2.single_act_visit<ary_col_t>("ARY COL", ary_es);
    df2.single_act_visit<vec_col_t>("VEC COL", vec_es);

    const auto  &ary_col_ref { df2.get_column<ary_col_t>("ARY COL") };
    const auto  &vec_col_ref { df2.get_column<vec_col_t>("VEC COL") };

    assert(ary_es.get_result() == 12);
    assert(vec_es.get_result() == 12);

    assert(std::abs(ary_col_ref[0][0] - 2.5) < 0.00001);
    assert(std::abs(ary_col_ref[0][2] - -1.65) < 0.00001);
    assert(std::abs(ary_col_ref[3][0] - -4.50252) < 0.00001);
    assert(std::abs(ary_col_ref[3][1] - 1.11552) < 0.00001);
    assert(std::abs(ary_col_ref[8][1] - 21.2502) < 0.0001);
    assert(std::abs(ary_col_ref[8][2] - -0.398169) < 0.000001);
    assert(std::abs(ary_col_ref[11][0] - -0.627266) < 0.000001);
    assert(std::abs(ary_col_ref[11][2] - 3.38414) < 0.00001);
    assert(std::abs(vec_col_ref[0][0] - 2.5) < 0.00001);
    assert(std::abs(vec_col_ref[0][2] - -1.65) < 0.00001);
    assert(std::abs(vec_col_ref[3][0] - -4.50252) < 0.00001);
    assert(std::abs(vec_col_ref[3][1] - 1.11552) < 0.00001);
    assert(std::abs(vec_col_ref[8][1] - 21.2502) < 0.0001);
    assert(std::abs(vec_col_ref[8][2] - -0.398169) < 0.000001);
    assert(std::abs(vec_col_ref[11][0] - -0.627266) < 0.000001);
    assert(std::abs(vec_col_ref[11][2] - 3.38414) < 0.00001);
}

// -----------------------------------------------------------------------------

static void test_HWExpoSmootherVisitor()  {

    std::cout << "\nTesting HWExpoSmootherVisitor{  } ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
        };
    StlVecType<double>         d1 =
        { 2.5, 2.45, -1.65, -0.1, -1.1, 1.87, 0.98,
          0.34, 1.56, -12.34, 2.3, -0.34, -1.9, 0.387,
          0.123, 1.06, -0.65, 2.03, 0.4, -1.0, 0.59,
          0.125, 1.9, -0.68, 2.0045, 50.8, -1.0, 0.78,
          0.48, 1.99, -0.97, 1.03, 8.678, -1.4, 1.59,
        };
    StlVecType<double>         d1_copy = d1;
    MyDataFrame                 df;

    df.load_data(std::move(idx), std::make_pair("dbl_col", d1));

    HWExpoSmootherVisitor<double>   es_v1(1, 1);

    df.single_act_visit<double>("dbl_col", es_v1);

    const auto  &col1 = df.get_column<double>("dbl_col");

    for (size_t i = 0; i < col1.size(); ++i)
       assert(fabs(col1[i] - d1_copy[i]) < 0.00001);

    HWExpoSmootherVisitor<double>   es_v2(0.3, 0.4);

    df.single_act_visit<double>("dbl_col", es_v2);

    auto    actual2 = StlVecType<double> {
        2.5, 2.45, 1.185, 0.4243, -0.471106, -0.282357, -0.158951, -0.127892,
        0.315996, -3.394, -2.67252, -2.36278, -2.37123, -1.6345, -0.955403,
        -0.0695294, 0.173125, 1.04821, 1.28958, 0.931793, 0.926526, 0.742956,
        1.0728, 0.628958, 0.966542, 15.9661, 15.1058, 13.1049, 10.1353,
        7.35094, 3.87058, 1.45345, 2.00505, 0.168523, -0.408269
    };

    for (size_t i = 0; i < col1.size(); ++i)
       assert(fabs(col1[i] - actual2[i]) < 0.0001);

    df.get_column<double>("dbl_col") = d1_copy;

    HWExpoSmootherVisitor<double>   es_v3(0.8, 0.8);

    df.single_act_visit<double>("dbl_col", es_v3);

    auto    actual3 = StlVecType<double> {
        2.5, 2.45, -0.84, -0.7764, -1.13078, 1.19404, 1.37962, 0.648979,
        1.2811, -9.53398, -1.78085, 0.26952, -0.958499, 0.0229365, 0.241024,
        0.958706, -0.200929, 1.42374, 0.832679, -0.682447, 0.0832937, 0.188734,
        1.58903, 0.00411128, 1.3969, 41.1007, 13.809, 0.296909, -2.33634,
        0.14747, -0.54455, 0.644758, 7.24757, 1.42121, 0.842363
    };

    for (size_t i = 0; i < col1.size(); ++i)
       assert(fabs(col1[i] - actual3[i]) < 0.0001);

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    StlVecType<ary_col_t>   ary_col  {
        {   2.5,     2.45, -1.65  },
        {  -0.1,    -1.1,   1.87  },
        {   0.98,    0.34,  1.56  },
        { -12.34,    2.3,  -0.34  },
        {  -1.9,     0.387, 0.123 },
        {   1.06,   -0.65,  2.03  },
        {   0.4,    -1.0,   0.59  },
        {   0.125,   1.9,  -0.68  },
        {   2.0045, 50.8,  -1.0   },
        {   0.78,    0.48,  1.99  },
        {  -0.97,    1.03,  8.678 },
        {  -1.4,     1.59,  0.7   }
    };
    StlVecType<vec_col_t>   vec_col  {
        {   2.5,     2.45, -1.65  },
        {  -0.1,    -1.1,   1.87  },
        {   0.98,    0.34,  1.56  },
        { -12.34,    2.3,  -0.34  },
        {  -1.9,     0.387, 0.123 },
        {   1.06,   -0.65,  2.03  },
        {   0.4,    -1.0,   0.59  },
        {   0.125,   1.9,  -0.68  },
        {   2.0045, 50.8,  -1.0   },
        {   0.78,    0.48,  1.99  },
        {  -0.97,    1.03,  8.678 },
        {  -1.4,     1.59,  0.7   }
    };

    df.load_column<ary_col_t>("ARY COL", std::move(ary_col),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC COL", std::move(vec_col),
                              nan_policy::dont_pad_with_nans);

    const ary_col_t                     ary_alfa = { 0.8, 0.8, 0.8 };
    const ary_col_t                     ary_beta = { 0.8, 0.8, 0.8 };
    HWExpoSmootherVisitor<ary_col_t>    ary_es (ary_alfa, ary_beta);
    const vec_col_t                     vec_alfa = { 0.8, 0.8, 0.8 };
    const vec_col_t                     vec_beta = { 0.8, 0.8, 0.8 };
    HWExpoSmootherVisitor<vec_col_t>    vec_es (vec_alfa, vec_beta);

    df.single_act_visit<ary_col_t>("ARY COL", ary_es);
    df.single_act_visit<vec_col_t>("VEC COL", vec_es);

    assert(ary_es.get_result() == 12);
    assert(vec_es.get_result() == 12);

    const auto  &ary_col_ref { df.get_column<ary_col_t>("ARY COL") };
    const auto  &vec_col_ref { df.get_column<vec_col_t>("VEC COL") };

    assert(std::abs(ary_col_ref[0][0] - 2.5) < 0.00001);
    assert(std::abs(ary_col_ref[0][2] - -1.65) < 0.00001);
    assert(std::abs(ary_col_ref[3][0] - -9.87216) < 0.00001);
    assert(std::abs(ary_col_ref[3][1] - 1.63712) < 0.00001);
    assert(std::abs(ary_col_ref[8][1] - 41.1924) < 0.0001);
    assert(std::abs(ary_col_ref[8][2] - -1.10146) < 0.00001);
    assert(std::abs(ary_col_ref[11][0] - -1.53468) < 0.00001);
    assert(std::abs(ary_col_ref[11][2] - 3.14189) < 0.00001);
    assert(std::abs(vec_col_ref[0][0] - 2.5) < 0.00001);
    assert(std::abs(vec_col_ref[0][2] - -1.65) < 0.00001);
    assert(std::abs(vec_col_ref[3][0] - -9.87216) < 0.00001);
    assert(std::abs(vec_col_ref[3][1] - 1.63712) < 0.00001);
    assert(std::abs(vec_col_ref[8][1] - 41.1924) < 0.0001);
    assert(std::abs(vec_col_ref[8][2] - -1.10146) < 0.00001);
    assert(std::abs(vec_col_ref[11][0] - -1.53468) < 0.00001);
    assert(std::abs(vec_col_ref[11][2] - 3.14189) < 0.00001);
}

// -----------------------------------------------------------------------------

static StlVecType<std::string>
add_columns(MyDataFrame::IndexVecType::const_iterator,
            MyDataFrame::IndexVecType::const_iterator,
            StlVecType<double>::const_iterator b_citer1,
            StlVecType<double>::const_iterator e_citer1,
            StlVecType<double>::const_iterator b_citer2,
            StlVecType<double>::const_iterator e_citer2,
            StlVecType<std::string>::const_iterator b_citer3,
            StlVecType<std::string>::const_iterator e_citer3)  {

    const std::size_t           col_s =
        std::min ({ std::distance(b_citer1, e_citer1),
                    std::distance(b_citer2, e_citer2),
                    std::distance(b_citer3, e_citer3) });
    StlVecType<std::string>    result (col_s);

    for (std::size_t i = 0; i < col_s; ++i)
        result[i] =
            *(b_citer3 + i) + std::to_string(*(b_citer1 + i) + *(b_citer2 + i));
    return (result);
}

// --------------------------------------

static void test_consolidate()  {

    std::cout << "\nTesting consolidate( ) ..." << std::endl;

    MyDataFrame df;

    StlVecType<unsigned long>  idxvec = {
        1UL, 2UL, 3UL, 10UL, 5UL, 7UL, 8UL, 12UL, 9UL, 12UL,
        10UL, 13UL, 10UL, 15UL, 14UL
    };
    StlVecType<double>         dblvec = {
        0.0, 15.0, 14.0, 2.0, 1.0, 12.0, 11.0, 8.0, 7.0, 6.0,
        5.0, 4.0, 3.0, 9.0, 10.0
    };
    StlVecType<double>         dblvec2 = {
        100.0, 101.0, 102.0, 103.0, 104.0, 105.0, 106.55, 107.34, 1.8, 111.0,
        112.0, 113.0, 114.0, 115.0, 116.0
    };
    StlVecType<int>            intvec = { 1, 2, 3, 4, 5, 8, 6, 7, 11, 14, 9 };
    StlVecType<std::string>    strvec = {
        "zz", "bb", "cc", "ww", "ee", "ff", "gg", "hh", "ii", "jj",
        "kk", "ll", "mm", "nn", "oo"
    };

    df.load_data(std::move(idxvec),
                 std::make_pair("dbl_col", dblvec),
                 std::make_pair("dbl_col_2", dblvec2),
                 std::make_pair("str_col", strvec));
    df.load_column("int_col", std::move(intvec),
                   nan_policy::dont_pad_with_nans);

    df.consolidate<double, double, std::string, std::string>
        ("dbl_col", "dbl_col_2", "str_col", "new_str_col", add_columns, true);
    assert(! df.has_column("dbl_col"));
    assert(! df.has_column("dbl_col_2"));
    assert(! df.has_column("str_col"));
    assert(df.has_column("new_str_col"));

    const auto                     &new_str_col =
        df.get_column<std::string>("new_str_col");
    const StlVecType<const char *> actual = {
        "zz100.000000", "bb116.000000", "cc116.000000", "ww105.000000",
        "ee105.000000", "ff117.000000", "gg117.550000", "hh115.340000",
        "ii8.800000", "jj117.000000", "kk117.000000", "ll117.000000",
        "mm117.000000", "nn124.000000", "oo126.000000"
    };

    for (size_t idx = 0; idx < actual.size(); ++idx)
       assert(new_str_col[idx] == actual[idx]);
}

// -----------------------------------------------------------------------------

static void test_ExtremumSubArrayVisitor()  {

    std::cout << "\nTesting ExtremumSubArrayVisitor{  } ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
        };
    MyDataFrame                 df;

    df.load_index(std::move(idx));
    df.load_column<double>("dbl_col1",
                           { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("dbl_col2",
                           { -3, 1, -8, 4, -1, 2, 1, -5, 5 },
                           nan_policy::dont_pad_with_nans);

    auto                            vw = df.get_view<double>( { "dbl_col1" });
    ExtremumSubArrayVisitor<double> msa_v;

    vw.visit<double>("dbl_col1", msa_v);
    assert(msa_v.get_result() == 55);
    assert(msa_v.get_begin_idx() == 0);
    assert(msa_v.get_end_idx() == 10);

    df.visit<double>("dbl_col2", msa_v);
    assert(msa_v.get_result() == 6);
    assert(msa_v.get_begin_idx() == 3);
    assert(msa_v.get_end_idx() == 7);
}

// -----------------------------------------------------------------------------

static void test_NExtremumSubArrayVisitor()  {

    std::cout << "\nTesting NExtremumSubArrayVisitor{  } ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
        };
    MyDataFrame                 df;

    df.load_index(std::move(idx));
    df.load_column<double>("dbl_col1",
                           { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10 },
                           nan_policy::dont_pad_with_nans);
    df.load_column<double>("dbl_col2",
                           { -3, 1, -8, 4, -1, 2, 1, -5, 5 },
                           nan_policy::dont_pad_with_nans);

    NExtremumSubArrayVisitor<5, double> msa_v;

    df.single_act_visit<double>("dbl_col1", msa_v);
    assert(msa_v.get_result().size() == 1);
    assert((msa_v.get_result()[0].sum == 55));
    assert((msa_v.get_result()[0].begin_index == 0));
    assert((msa_v.get_result()[0].end_index == 10));

    NExtremumSubArrayVisitor<4, double> msa_v2;

    df.single_act_visit<double>("dbl_col2", msa_v2);
    assert(msa_v2.get_result().size() == 4);
    assert((msa_v2.get_result()[0].sum == -3));
    assert((msa_v2.get_result()[0].begin_index == 0));
    assert((msa_v2.get_result()[0].end_index == 1));
    assert((msa_v2.get_result()[1].sum == 1));
    assert((msa_v2.get_result()[1].begin_index == 1));
    assert((msa_v2.get_result()[1].end_index == 2));
    assert((msa_v2.get_result()[2].sum == 5));
    assert((msa_v2.get_result()[2].begin_index == 8));
    assert((msa_v2.get_result()[2].end_index == 9));
    assert((msa_v2.get_result()[3].sum == 6));
    assert((msa_v2.get_result()[3].begin_index == 3));
    assert((msa_v2.get_result()[3].end_index == 7));

    NMinSubArrayVisitor<5, double>   msa_v3;

    df.single_act_visit<double>("dbl_col1", msa_v3);
    assert(msa_v3.get_result().size() == 5);
    assert((msa_v3.get_result()[0].sum == 5));
    assert((msa_v3.get_result()[0].begin_index == 4));
    assert((msa_v3.get_result()[0].end_index == 5));
    assert((msa_v3.get_result()[1].sum == 4));
    assert((msa_v3.get_result()[1].begin_index == 3));
    assert((msa_v3.get_result()[1].end_index == 4));
    assert((msa_v3.get_result()[2].sum == 3));
    assert((msa_v3.get_result()[2].begin_index == 2));
    assert((msa_v3.get_result()[2].end_index == 3));
    assert((msa_v3.get_result()[3].sum == 2));
    assert((msa_v3.get_result()[3].begin_index == 1));
    assert((msa_v3.get_result()[3].end_index == 2));
    assert((msa_v3.get_result()[4].sum == 1));
    assert((msa_v3.get_result()[4].begin_index == 0));
    assert((msa_v3.get_result()[4].end_index == 1));

    df.single_act_visit<double>("dbl_col2", msa_v3);
    assert(msa_v3.get_result().size() == 5);
    assert((msa_v3.get_result()[0].sum == 2));
    assert((msa_v3.get_result()[0].begin_index == 5));
    assert((msa_v3.get_result()[0].end_index == 6));
    assert((msa_v3.get_result()[1].sum == 1));
    assert((msa_v3.get_result()[1].begin_index == 6));
    assert((msa_v3.get_result()[1].end_index == 7));
    assert((msa_v3.get_result()[2].sum == -1));
    assert((msa_v3.get_result()[2].begin_index == 4));
    assert((msa_v3.get_result()[2].end_index == 5));
    assert((msa_v3.get_result()[3].sum == -5));
    assert((msa_v3.get_result()[3].begin_index == 7));
    assert((msa_v3.get_result()[3].end_index == 8));
    assert((msa_v3.get_result()[4].sum == -10));
    assert((msa_v3.get_result()[4].begin_index == 0));
    assert((msa_v3.get_result()[4].end_index == 3));
}

// -----------------------------------------------------------------------------

static void test_LowessVisitor()  {

    using MyDataFrame = StdDataFrame<unsigned long>;

    std::cout << "\nTesting LowessVisitor{  } ..." << std::endl;

    std::vector<unsigned long>  indx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
        };
    std::vector<double>         x_vec = {
        0.5578196, 2.0217271, 2.5773252, 3.4140288, 4.3014084, 4.7448394,
        5.1073781, 6.5411662, 6.7216176, 7.2600583, 8.1335874, 9.1224379,
        1.9296663, 2.3797674, 3.2728619, 4.2767453, 5.3731026, 5.6476637,
        8.5605355, 8.5866354, 8.7572812,
    };
    std::vector<double>         y_vec = {
        18.63654, 103.49646, 150.35391, 190.51031, 208.70115, 213.71135,
        228.49353, 233.55387, 234.55054, 223.89225, 227.68339, 223.91982,
        168.01999, 164.95750, 152.61107, 160.78742, 168.55567, 152.42658,
        221.70702, 222.69040, 243.18828,
    };
    MyDataFrame                df;

    df.load_data(std::move(indx),
                 std::make_pair("indep_var", x_vec),
                 std::make_pair("dep_var", y_vec));

    LowessVisitor<double>   l_v;

    df.single_act_visit<double, double>("dep_var", "indep_var", l_v);

    auto    actual_yfit = std::vector<double> {
       67.988, 119.351, 122.673, 135.574, 142.677, 165.901, 169.442, 185.5469,
       185.946, 191.751, 197.912, 202.10997, 206.052, 214.933, 216.473,
       220.319, 226.653, 229.068, 229.203, 230.054, 231.714,
    };

    for (size_t idx = 0; idx < actual_yfit.size(); ++idx)
        assert(fabs(l_v.get_result()[idx] - actual_yfit[idx]) < 0.001);

    auto    actual_weights = std::vector<double> {
        0.665908, 0.674181, 0.945216, 0.873828, 0.991117, 0.973495, 0.934069,
        0.909536, 0.923308, 0.928475, 0.863709, 0.837148, 0.612762, 0.948307,
        0.951239, 0.998073, 0.99984, 0.991830, 0.993602, 0.974109, 0.990844,
    };

    for (size_t idx = 0; idx < actual_weights.size(); ++idx)
        assert(fabs(l_v.get_residual_weights()[idx] -
                    actual_weights[idx]) < 0.00001);

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3 };

    std::vector<double> vec_md_x {
        0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0
    };

    df.load_column<double>("MD X", std::move(vec_md_x),
                           nan_policy::dont_pad_with_nans);

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    std::vector<ary_col_t>  ary_md_y  {
        { 0.00, -0.52, -1.02 }, { 0.68, -0.27, -0.49 }, { 0.95, 0.01, 0.18 },
        { 0.73, 0.08, 0.82 }, { 0.17, 0.33, 1.18 }, { -0.33, 0.52, 1.23 },
        { -0.65, 0.70, 1.04 }, { -0.60, 0.89, 0.74 }, { -0.11, 1.12, 0.58 },
        { 0.45, 1.33, 0.74 }
    };
    std::vector<vec_col_t>  vec_md_y  {
        { 0.00, -0.52, -1.02 }, { 0.68, -0.27, -0.49 }, { 0.95, 0.01, 0.18 },
        { 0.73, 0.08, 0.82 }, { 0.17, 0.33, 1.18 }, { -0.33, 0.52, 1.23 },
        { -0.65, 0.70, 1.04 }, { -0.60, 0.89, 0.74 }, { -0.11, 1.12, 0.58 },
        { 0.45, 1.33, 0.74 }
    };

    df.load_column<ary_col_t>("ARY MD Y", std::move(ary_md_y),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC MD Y", std::move(vec_md_y),
                              nan_policy::dont_pad_with_nans);

    LowessVisitor<ary_col_t>    ary_low { 3, 0.6, 0, true };
    LowessVisitor<vec_col_t>    vec_low { 3, 0.6, 0, true };

    df.single_act_visit<ary_col_t, double>("ARY MD Y", "MD X", ary_low);
    df.single_act_visit<vec_col_t, double>("VEC MD Y", "MD X", vec_low);

    assert(ary_low.get_result().size() == dim);
    for (const auto &vec : ary_low.get_result())
        assert(vec.size() == 10);
    assert(std::fabs(ary_low.get_result()[0][0] - 0.254468) < 0.000001);
    assert(std::fabs(ary_low.get_result()[0][5] - -0.2062) < 0.0001);
    assert(std::fabs(ary_low.get_result()[0][9] - 0.311072) < 0.000001);
    assert(std::fabs(ary_low.get_result()[1][0] - -0.493809) < 0.000001);
    assert(std::fabs(ary_low.get_result()[1][5] - 0.510652) < 0.000001);
    assert(std::fabs(ary_low.get_result()[1][9] - 1.32677) < 0.00001);
    assert(std::fabs(ary_low.get_result()[2][0] - -1.03928) < 0.00001);
    assert(std::fabs(ary_low.get_result()[2][5] - 1.08052) < 0.00001);
    assert(std::fabs(ary_low.get_result()[2][9] - 0.619019) < 0.000001);

    const auto  &ary_resi { ary_low.get_residual_weights() };

    assert(ary_resi.size() == 10);
    assert(std::fabs(ary_resi[0] - 0.930982) < 0.000001);
    assert(std::fabs(ary_resi[5] - 0.9601) < 0.0001);
    assert(std::fabs(ary_resi[9] - 0.96409) < 0.00001);

    assert(vec_low.get_result().size() == dim);
    for (const auto &vec : vec_low.get_result())
        assert(vec.size() == 10);
    assert(std::fabs(vec_low.get_result()[0][0] - 0.254468) < 0.000001);
    assert(std::fabs(vec_low.get_result()[0][5] - -0.2062) < 0.0001);
    assert(std::fabs(vec_low.get_result()[0][9] - 0.311072) < 0.000001);
    assert(std::fabs(vec_low.get_result()[1][0] - -0.493809) < 0.000001);
    assert(std::fabs(vec_low.get_result()[1][5] - 0.510652) < 0.000001);
    assert(std::fabs(vec_low.get_result()[1][9] - 1.32677) < 0.00001);
    assert(std::fabs(vec_low.get_result()[2][0] - -1.03928) < 0.00001);
    assert(std::fabs(vec_low.get_result()[2][5] - 1.08052) < 0.00001);
    assert(std::fabs(vec_low.get_result()[2][9] - 0.619019) < 0.000001);

    const auto  &vec_resi { vec_low.get_residual_weights() };

    assert(vec_resi.size() == 10);
    assert(std::fabs(vec_resi[0] - 0.930982) < 0.000001);
    assert(std::fabs(vec_resi[5] - 0.9601) < 0.0001);
    assert(std::fabs(vec_resi[9] - 0.96409) < 0.00001);
}

// -----------------------------------------------------------------------------

static void test_StepRollAdopter()  {

    std::cout << "\nTesting StepRollAdopter{ } ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123463,
          123464, 123458, 123459, 123460, 123461, 123462
        };
    StlVecType<double> d1 =
        { 1, 2, 3, 4, 5, 1, 2, 3, 4, 5, 1, 2, 3, 4, 5, 1, 2, 3, 4, 5 };
    MyDataFrame         df;

    df.load_data(std::move(idx), std::make_pair("col_1", d1));

    StepRollAdopter<MeanVisitor<double>, double>  mean_roller(
        MeanVisitor<double>(), 5);
    auto                                          result =
        df.single_act_visit<double>("col_1", mean_roller).get_result();

    assert(result == 1.0);

    StepRollAdopter<MeanVisitor<double>, double>  mean_roller2(
        MeanVisitor<double>(), 3);

    result = df.single_act_visit<double>("col_1", mean_roller2).get_result();
    assert(result == 2.857142857142857);
}

// -----------------------------------------------------------------------------

static void test_DecomposeVisitor()  {

    using MyDataFrame = StdDataFrame<unsigned long>;

    std::cout << "\nTesting DecomposeVisitor{  } ..." << std::endl;

    std::vector<double>         y_vec =
        { 131.157, 131.367, 132.215, 132.725, 132.648, 130.585, 130.701,
          129.631, 129.168, 129.554, 129.467, 129.670, 128.397, 129.014,
          129.496, 131.067, 130.219, 128.947, 129.602, 128.118, 127.356,
          127.231, 127.154, 128.417, 129.091, 129.082, 128.937, 130.441,
          129.371, 129.294, 129.381, 129.564, 129.708, 130.701, 130.663,
          130.113, 130.046, 130.393, 128.026, 129.204, 130.530, 129.499,
          129.266, 129.357, 130.431, 131.810, 131.761, 131.675, 130.923,
          131.694, 133.005, 133.323, 134.152, 138.702, 137.719, 135.492,
          133.622, 134.518, 132.725, 131.839, 138.548, 140.996, 143.734,
          150.693, 151.108, 149.423, 150.416, 149.491, 151.273, 150.299,
          146.783, 147.173, 146.939, 147.290, 145.946, 142.624, 138.027,
          136.118, 129.650, 126.767, 130.809, 125.550, 130.732, 126.183,
          124.410, 114.748, 121.527, 114.904, 100.138, 105.144,
        };
    MyDataFrame                 df;

    df.load_data(MyDataFrame::gen_sequence_index(0, y_vec.size(), 1),
                 std::make_pair("IBM_closes", y_vec));

    DecomposeVisitor<double>    d_v (7, 0.6, 0.01);

    df.single_act_visit<double>("IBM_closes", d_v);

    auto    actual_trends = std::vector<double>
        { 130.613, 130.55, 130.489, 130.43, 130.372, 130.317, 130.263, 130.211,
          130.161, 130.111, 130.064, 130.017, 129.972, 129.928, 129.885,
          129.842, 129.801, 129.76, 129.72, 129.681, 129.642, 129.603, 129.564,
          129.526, 129.49, 129.458, 129.435, 129.459, 129.496, 129.546, 129.61,
          129.688, 129.78, 129.885, 130.002, 130.129, 130.267, 130.414,
          130.568, 130.73, 130.898, 131.071, 131.248, 131.429, 131.613,
          131.801, 131.994, 132.193, 132.4, 132.618, 132.847, 133.089, 133.343,
          133.594, 133.814, 133.958, 133.982, 133.867, 133.633, 133.329,
          133.013, 132.715, 132.449, 132.214, 131.88, 131.594, 131.336,
          131.094, 130.862, 130.636, 130.412, 130.191, 129.97, 129.749,
          129.527, 129.305, 129.082, 128.858, 128.633, 128.406, 128.178,
          127.949, 127.717, 127.484, 127.249, 127.012, 126.773, 126.531,
          126.288, 126.043
        };

    for (size_t idx = 0; idx < actual_trends.size(); ++idx)
        assert(fabs(d_v.get_trend()[idx] - actual_trends[idx]) < 0.001);

    auto    actual_seasonals = std::vector<double>
        { 0.499135, -0.362488, -0.0226401, -0.138991, -0.774313, -0.152695,
          0.951993, 0.499135, -0.362488, -0.0226401, -0.138991, -0.774313,
          -0.152695, 0.951993, 0.499135, -0.362488, -0.0226401, -0.138991,
          -0.774313, -0.152695, 0.951993, 0.499135, -0.362488, -0.0226401,
          -0.138991, -0.774313, -0.152695, 0.951993, 0.499135, -0.362488,
          -0.0226401, -0.138991, -0.774313, -0.152695, 0.951993, 0.499135,
          -0.362488, -0.0226401, -0.138991, -0.774313, -0.152695, 0.951993,
          0.499135, -0.362488, -0.0226401, -0.138991, -0.774313, -0.152695,
          0.951993, 0.499135, -0.362488, -0.0226401, -0.138991, -0.774313,
          -0.152695, 0.951993, 0.499135, -0.362488, -0.0226401, -0.138991,
          -0.774313, -0.152695, 0.951993, 0.499135, -0.362488, -0.0226401,
          -0.138991, -0.774313, -0.152695, 0.951993, 0.499135, -0.362488,
          -0.0226401, -0.138991, -0.774313, -0.152695, 0.951993, 0.499135,
          -0.362488, -0.0226401, -0.138991, -0.774313, -0.152695, 0.951993,
          0.499135, -0.362488, -0.0226401, -0.138991, -0.774313, -0.152695
        };

    for (size_t idx = 0; idx < actual_seasonals.size(); ++idx)
        assert(fabs(d_v.get_seasonal()[idx] - actual_seasonals[idx]) < 0.00001);

    auto    actual_residuals = std::vector<double>
        { 0.0450645, 1.17948, 1.74866, 2.43421, 3.04989, 0.420796, -0.514129,
          -1.07918, -0.630027, -0.534809, -0.457752, 0.427013, -1.42233,
          -1.86582, -0.887751, 1.58716, 0.440736, -0.674248, 0.656095,
          -1.41002, -3.2376, -2.87093, -2.04782, -1.08684, -0.260342, 0.397977,
          -0.345524, 0.0298508, -0.623855, 0.110697, -0.206247, 0.014974,
          0.702412, 0.968872, -0.290624, -0.515527, 0.141332, 0.0017837,
          -2.40348, -0.751754, -0.215182, -2.52399, -2.48155, -1.7098,
          -1.15976, 0.147774, 0.541487, -0.36517, -2.4292, -1.42281, 0.520609,
          0.256637, 0.94848, 5.88205, 4.05781, 0.58219, -0.858726, 1.01365,
          -0.88524, -1.35148, 6.30971, 8.4335, 10.3326, 17.98, 19.5905,
          17.8516, 19.2189, 19.171, 20.5634, 18.7112, 15.8714, 17.3448,
          16.992, 17.6804, 17.1932, 13.4718, 7.99313, 6.76106, 1.3799,
          -1.61643, 2.7699, -1.62422, 3.16745, -2.25312, -3.33817, -11.9014,
          -5.22295, -11.4883, -25.3757, -20.7463
        };

    for (size_t idx = 0; idx < actual_residuals.size(); ++idx)
        assert(fabs(d_v.get_residual()[idx] - actual_residuals[idx]) < 0.0001);

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3 };
    constexpr std::size_t   n { 24 };   // 6 full periods
    constexpr std::size_t   period { 4 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    const std::array<double, period>    seasonal_pattern_0 {
        1.0, -1.0,  0.5, -0.5
    };
    const std::array<double, period>    seasonal_pattern_1 {
        2.0, -2.0,  1.0, -1.0
    };
    const std::array<double, period>    seasonal_pattern_2 {
        0.5, -0.5,  0.3, -0.3
    };
    const std::array<double, n>         noise_0 {
         0.10, -0.05,  0.08, -0.03,  0.06, -0.09,
         0.04,  0.07, -0.06,  0.02, -0.04,  0.05,
        -0.07,  0.03,  0.09, -0.02,  0.05, -0.08,
         0.01,  0.06, -0.03,  0.04, -0.01,  0.07
    };
    const std::array<double, n>         noise_1 {
        -0.05,  0.08, -0.03,  0.06, -0.09,  0.04,
         0.07, -0.06,  0.02, -0.04,  0.05, -0.07,
         0.03,  0.09, -0.02,  0.05, -0.08,  0.01,
         0.06, -0.03,  0.04, -0.01,  0.07, -0.02
    };
    const std::array<double, n>         noise_2 {
         0.03, -0.02,  0.05, -0.01,  0.04, -0.03,
        -0.01,  0.02, -0.04,  0.06, -0.02,  0.03,
         0.01, -0.05,  0.02,  0.04, -0.01,  0.03,
        -0.02,  0.01,  0.05, -0.03,  0.02, -0.04
    };

    std::vector<vec_col_t>  vec_y(n, vec_col_t(dim));
    std::vector<ary_col_t>  ary_y(n);

    for (std::size_t t { 0 }; t < n; ++t)  {
        vec_y[t][0] = 1.0 * t + seasonal_pattern_0[t % period] + noise_0[t];
        vec_y[t][1] = 0.5 * t + seasonal_pattern_1[t % period] + noise_1[t];
        vec_y[t][2] = 2.0 * t + seasonal_pattern_2[t % period] + noise_2[t];
        ary_y[t][0] = vec_y[t][0];
        ary_y[t][1] = vec_y[t][1];
        ary_y[t][2] = vec_y[t][2];
    }
    df.load_column<ary_col_t>("ARY MD Y", std::move(ary_y),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC MD Y", std::move(vec_y),
                              nan_policy::dont_pad_with_nans);

    DecomposeVisitor<vec_col_t> vec_md_dcom {
        period,
        0.75,   // frac
        0.01,   // delta
        decompose_type::additive
    };
    DecomposeVisitor<ary_col_t> ary_md_dcom {
        period,
        0.75,   // frac
        0.01,   // delta
        decompose_type::additive
    };

    df.single_act_visit<ary_col_t>("ARY MD Y", ary_md_dcom);
    df.single_act_visit<vec_col_t>("VEC MD Y", vec_md_dcom);

    const auto  &trend { ary_md_dcom.get_trend() };
    const auto  &seasonal { ary_md_dcom.get_seasonal() };
    const auto  &residual { ary_md_dcom.get_residual() };

    assert(trend.size() == n);
    assert(seasonal.size() == n);
    assert(residual.size() == n);

    for (std::size_t i { 0 }; i < n; ++i)  {
        assert(trend[i].size() == dim);
        assert(seasonal[i].size() == dim);
        assert(residual[i].size() == dim);
    }

    // Trend checks
    // LOWESS with frac=0.75 on a clean linear signal should track it closely
    // in the middle of the series (endpoints have more bias). Tolerance ~1.0.
    //
    for (std::size_t i { 4 }; i < n - 4; ++i)  {
        assert(std::fabs(trend[i][0] - 1.0 * i) < 1.0);
        assert(std::fabs(trend[i][1] - 0.5 * i) < 1.0);
        assert(std::fabs(trend[i][2] - 2.0 * i) < 1.0);
    }

    // Seasonal periodicity checks
    // After tiling, seasonal[i] == seasonal[i % period] for i >= period
    //
    for (std::size_t i { period }; i < n; ++i)  {
        assert(std::fabs(seasonal[i][0] - seasonal[i % period][0]) < 1e-10);
        assert(std::fabs(seasonal[i][1] - seasonal[i % period][1]) < 1e-10);
        assert(std::fabs(seasonal[i][2] - seasonal[i % period][2]) < 1e-10);
    }

    // Seasonal centering check
    // Additive: sum of one period's seasonal values should be ~0 per channel
    //
    double  sum_0 { 0 }, sum_1 { 0 }, sum_2 { 0 };

    for (std::size_t t { 0 }; t < period; ++t)  {
        sum_0 += seasonal[t][0];
        sum_1 += seasonal[t][1];
        sum_2 += seasonal[t][2];
    }
    assert(std::fabs(sum_0) < 0.5);
    assert(std::fabs(sum_1) < 0.5);
    assert(std::fabs(sum_2) < 0.5);

    // Residual magnitude check
    // With clean synthetic data residuals should be small
    //
    for (std::size_t t { 2 }; t < n - 2; ++t)  {
        assert(std::fabs(residual[t][0]) < 1.5);
        assert(std::fabs(residual[t][1]) < 1.5);
        assert(std::fabs(residual[t][2]) < 1.5);
    }
}

// -----------------------------------------------------------------------------

static void test_DT_IBM_data()  {

    std::cout << "\nTesting DT_IBM_data(  ) ..." << std::endl;

    typedef StdDataFrame<DateTime>  DT_DataFrame;

    DT_DataFrame    df;

    try  {
        df.read("DT_IBM.csv", io_format::csv2);

        assert(df.get_column<double>("IBM_Open")[0] == 98.4375);
        assert(df.get_column<double>("IBM_Close")[18] == 97.875);
        assert(df.get_index()[18] == DateTime(DateTime::DateType(20001128)));
        assert(fabs(df.get_column<double>("IBM_High")[5030] - 111.8) < 0.001);
        assert(df.get_column<long>("IBM_Volume")[5022] == 21501100L);
        assert(df.get_index()[5020] == DateTime(DateTime::DateType(20201016)));
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// --------------------------------------------------------------------

static void test_TTestVisitor()  {

    std::cout << "\nTesting TTestVisitor{  } ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466,
          123467, 123468, 123469, 123470, 123471, 123472, 123473,
        };
    StlVecType<double>         x_vec = {
        0.5578196, 2.0217271, 2.5773252, 3.4140288, 4.3014084, 4.7448394,
        5.1073781, 6.5411662, 6.7216176, 7.2600583, 8.1335874, 9.1224379,
        1.9296663, 2.3797674, 3.2728619, 4.2767453, 5.3731026, 5.6476637,
        8.5605355, 8.5866354, 8.7572812,
    };
    StlVecType<double>         y_vec = {
        18.63654, 103.49646, 150.35391, 190.51031, 208.70115, 213.71135,
        228.49353, 233.55387, 234.55054, 223.89225, 227.68339, 223.91982,
        168.01999, 164.95750, 152.61107, 160.78742, 168.55567, 152.42658,
        221.70702, 222.69040, 243.18828,
    };
    StlVecType<double>         z_vec = {
        0.5578296, 2.0217275, 2.5773252, 3.4140288, 4.3084084, 4.7448394,
        5.1079781, 6.5411662, 6.1216176, 7.1600583, 8.1335174, 9.1223379,
        1.9296663, 2.3727674, 3.2728619, 4.2767953, 5.3731056, 5.6426637,
        8.5602355, 8.5866354, 8.7572819,
    };
    MyDataFrame                 df;

    df.load_data(std::move(idx),
                 std::make_pair("x_data", x_vec),
                 std::make_pair("y_data", y_vec),
                 std::make_pair("z_data", z_vec));

    TTestVisitor<double>    tt_v (false);

    df.visit<double, double>("x_data", "y_data", tt_v);
    assert(fabs(tt_v.get_result() - -15.3585) < 0.0001);
    assert(tt_v.get_deg_freedom() == 20);

    df.visit<double, double>("x_data", "z_data", tt_v);
    assert(fabs(tt_v.get_result() - 0.0421697) < 0.000001);
    assert(tt_v.get_deg_freedom() == 40);

    TTestVisitor<double>    tt_v2 (true);

    df.visit<double, double>("x_data", "y_data", tt_v2);
    assert(fabs(tt_v2.get_result() - -15.9748) < 0.0001);
    assert(tt_v2.get_deg_freedom() == 20);

    df.visit<double, double>("x_data", "z_data", tt_v2);
    assert(fabs(tt_v2.get_result() - 1.16854) < 0.00001);
    assert(tt_v2.get_deg_freedom() == 20);
}

// -----------------------------------------------------------------------------

static void test_MassIndexVisitor()  {

    std::cout << "\nTesting MassIndexVisitor{  } ..." << std::endl;

    StlVecType<unsigned long>  idx = {
        123450, 123451, 123452, 123453, 123454, 123455, 123456, 123457,
        123458, 123459, 123460, 123461, 123462, 123466, 123467, 123468,
        123469, 123470, 123471, 123472, 123473,
    };
    StlVecType<double>         high = {
        121.75, 122.75, 124.83, 124.39, 135.5, 132, 128.25, 127.15, 126.94,
        125.22, 126.43, 127.35, 120.15, 117.69, 116.06, 116.62, 114.9, 112.22,
        109.73, 109.64, 111.8,
    };
    StlVecType<double>         low = {
        118.82, 121.05, 121.59, 122.32, 129.77, 127.6, 126.44, 124.46, 125.13,
        123.85, 124.66, 125.08, 116.84, 117.69, 112.98, 115.53, 111.84, 110.03,
        105.92, 106.55, 107.75,
    };
    MyDataFrame                 df;

    df.load_data(std::move(idx),
                 std::make_pair("high", high),
                 std::make_pair("low", low));

    MassIndexVisitor<double, unsigned long, 64>    mi_v (3, 5);

    // The values here are nonsensical, because the time-series and periods
    // are too short
    //
    df.single_act_visit<double, double>("high", "low", mi_v);

    assert(mi_v.get_result().size() == 21);
    assert(std::isnan(mi_v.get_result()[0]));
    assert(std::isnan(mi_v.get_result()[3]));
    assert(fabs(mi_v.get_result()[6] - 5.21367) < 0.00001);
    assert(fabs(mi_v.get_result()[10] - 4.3473) < 0.0001);
    assert(fabs(mi_v.get_result()[20] - 5.51902) < 0.00001);
    assert(fabs(mi_v.get_result()[17] - 4.87194) < 0.0001);
}

// -----------------------------------------------------------------------------

static void test_HullRollingMeanVisitor()  {

    std::cout << "\nTesting HullRollingMeanVisitor{ } ..." << std::endl;

    StlVecType<unsigned long>  ulgvec2 =
        { 123450, 123451, 123452, 123450, 123455, 123450, 123449,
          123450, 123451, 123450, 123452, 123450, 123455, 123450,
          123454, 123450, 123450, 123457, 123458, 123459, 123450,
          123441, 123442, 123432, 123450, 123450, 123435, 123450,
          123441, 123442, 123432, 123450, 123450, 123435, 123450,
          123441, 123442, 123432, 123450, 123450, 123435, 123450 };
    StlVecType<double>         dbl_vec =
        { 1, 2, 3, 4, 5, 3, 7, 3, 9, 10, 3, 2, 3, 14,
          2, 2, 2, 3, 2, 3, 3, 3, 3, 3, 36, 2, 45, 2,
          2, 3, 5, 6, 7, 7, 8, 1, 10, 11, 9, 8, 7, 6 };
    MyDataFrame                 df;

    df.load_data(std::move(ulgvec2), std::make_pair("col_1", dbl_vec));

    HullRollingMeanVisitor<double, unsigned long, 64>  hull_roller(6);
    const auto                      &result =
        df.single_act_visit<double>("col_1", hull_roller).get_result();

    assert(result.size() == 42);
    assert(std::isnan(result[0]));
    assert(std::isnan(result[1]));
    assert(std::isnan(result[4]));
    assert(abs(result[5] - 4.19048) < 0.00001);
    assert(abs(result[6] - 5.42857) < 0.00001);
    assert(abs(result[10] - 7.61905) < 0.00001);
    assert(abs(result[20] - 2.95238) < 0.00001);
    assert(abs(result[41] - 6.12698) < 0.0001);
    assert(abs(result[40] - 7.84127) < 0.00001);
    assert(abs(result[39] - 9.93651) < 0.00001);
    assert(abs(result[38] - 10.9365) < 0.0001);
}

// -----------------------------------------------------------------------------

static void test_RollingMidValueVisitor()  {

    std::cout << "\nTesting RollingMidValueVisitor{  } ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456, 123457,
          123458, 123459, 123460, 123461, 123462, 123466, 123467, 123468,
          123469, 123470, 123471, 123472, 123473,
        };
    StlVecType<double>         high = {
        121, 122, 124, 124.5, 135.5, 132, 128, 127, 126,
        125, 126.5, 127, 120, 117, 116, 116.5, 114, 112,
        109, 109.5, 111,
    };
    StlVecType<double>         low = {
        118, 121, 121.5, 122, 129, 127, 126, 124, 125,
        123, 124, 125, 116, 114, 112, 115, 111, 110,
        105, 106, 107,
    };
    MyDataFrame                 df;

    df.load_data(std::move(idx),
                 std::make_pair("high", high),
                 std::make_pair("low", low));

    RollingMidValueVisitor<double, unsigned long, 64>  rmv_v (5);

    df.single_act_visit<double, double>("low", "high", rmv_v);
    assert(rmv_v.get_result().size() == 21);
    assert(std::isnan(rmv_v.get_result()[0]));
    assert(std::isnan(rmv_v.get_result()[1]));
    assert(std::isnan(rmv_v.get_result()[3]));
    assert(rmv_v.get_result()[4] == 126.75);
    assert(rmv_v.get_result()[5] == 128.25);
    assert(rmv_v.get_result()[10] == 125.5);
    assert(rmv_v.get_result()[11] == 125);
    assert(rmv_v.get_result()[20] == 109.5);
    assert(rmv_v.get_result()[19] == 110.75);
}

// -----------------------------------------------------------------------------

static void test_DrawdownVisitor()  {

    std::cout << "\nTesting DrawdownVisitor{  } ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456, 123457,
          123458, 123459, 123460, 123461, 123462, 123466, 123467, 123468,
          123469, 123470, 123471, 123472, 123473,
        };
    StlVecType<double>         close = {
        121, 122, 124, 124.5, 135.5, 132, 128, 127, 126,
        125, 126.5, 127, 120, 135.6, 116, 116.5, 114, 112,
        109, 136, 111,
    };
    MyDataFrame                 df;

    df.load_data(std::move(idx), std::make_pair("close", close));

    DrawdownVisitor<double, unsigned long, 64> dd_v;

    df.single_act_visit<double>("close", dd_v);
    assert(dd_v.get_result().size() == 21);
    assert(dd_v.get_log_drawdown().size() == 21);
    assert(dd_v.get_pct_drawdown().size() == 21);
    assert(dd_v.get_result()[0] == 0);
    assert(dd_v.get_log_drawdown()[0] == 0);
    assert(dd_v.get_pct_drawdown()[0] == 0);
    assert(dd_v.get_result()[3] == 0);
    assert(dd_v.get_log_drawdown()[3] == 0);
    assert(dd_v.get_pct_drawdown()[3] == 0);
    assert(dd_v.get_result()[13] == 0);
    assert(dd_v.get_log_drawdown()[13] == 0);
    assert(dd_v.get_pct_drawdown()[13] == 0);
    assert(dd_v.get_result()[19] == 0);
    assert(dd_v.get_log_drawdown()[19] == 0);
    assert(dd_v.get_pct_drawdown()[19] == 0);
    assert(dd_v.get_result()[8] == 9.5);
    assert(std::abs(dd_v.get_log_drawdown()[8] - 0.0726897) < 0.000001);
    assert(std::abs(dd_v.get_pct_drawdown()[8] - 0.0701107) < 0.000001);
    assert(std::abs(dd_v.get_result()[15] - 19.1) < 0.00001);
    assert(std::abs(dd_v.get_log_drawdown()[15] - 0.151818) < 0.00001);
    assert(std::abs(dd_v.get_pct_drawdown()[15] - 0.140855) < 0.00001);
    assert(std::abs(dd_v.get_result()[20] - 25) < 0.00001);
    assert(std::abs(dd_v.get_log_drawdown()[20] - 0.203125) < 0.00001);
    assert(std::abs(dd_v.get_pct_drawdown()[20] - 0.183824) < 0.00001);
}

// -----------------------------------------------------------------------------

static void test_WilliamPrcRVisitor()  {

    std::cout << "\nTesting WilliamPrcRVisitor{  } ..." << std::endl;

    typedef StdDataFrame64<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);

        WilliamPrcRVisitor<double, std::string, 64> wpr_v;

        df.single_act_visit<double, double, double>
            ("IBM_Low", "IBM_High", "IBM_Close", wpr_v);

        assert(wpr_v.get_result().size() == 5031);
        assert(std::isnan(wpr_v.get_result()[0]));
        assert(std::isnan(wpr_v.get_result()[12]));
        assert(std::abs(wpr_v.get_result()[14] - -46.0784) < 0.0001);
        assert(std::abs(wpr_v.get_result()[20] - -85.2941) < 0.0001);
        assert(std::abs(wpr_v.get_result()[5030] - -73.2151) < 0.0001);
        assert(std::abs(wpr_v.get_result()[5026] - -98.3939) < 0.0001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_PSLVisitor()  {

    std::cout << "\nTesting PSLVisitor{  } ..." << std::endl;

    typedef StdDataFrame64<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);

        PSLVisitor<double, std::string, 64> psl_v;

        df.single_act_visit<double, double>("IBM_Close", "IBM_Open", psl_v);
        assert(psl_v.get_result().size() == 5031);
        assert(std::isnan(psl_v.get_result()[0]));
        assert(std::isnan(psl_v.get_result()[12]));
        assert(std::abs(psl_v.get_result()[14] - 57.1429) < 0.0001);
        assert(std::abs(psl_v.get_result()[20] - 42.8571) < 0.0001);
        assert(std::abs(psl_v.get_result()[5030] - 42.8571) < 0.0001);
        assert(std::abs(psl_v.get_result()[5026] - 42.8571) < 0.0001);
        assert(std::abs(psl_v.get_result()[5021] - 57.1429) < 0.0001);

        df.single_act_visit<double>("IBM_Close", psl_v);
        assert(psl_v.get_result().size() == 5031);
        assert(std::isnan(psl_v.get_result()[0]));
        assert(std::isnan(psl_v.get_result()[12]));
        assert(std::abs(psl_v.get_result()[14] - 50) < 0.0001);
        assert(std::abs(psl_v.get_result()[20] - 42.8571) < 0.0001);
        assert(std::abs(psl_v.get_result()[5030] - 42.8571) < 0.0001);
        assert(std::abs(psl_v.get_result()[5026] - 42.8571) < 0.0001);
        assert(std::abs(psl_v.get_result()[5021] - 42.8571) < 0.0001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_CCIVisitor()  {

    std::cout << "\nTesting CCIVisitor{  } ..." << std::endl;

    typedef StdDataFrame64<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);

        CCIVisitor<double, std::string, 64> cci_v;

        df.single_act_visit<double, double, double>
            ("IBM_Low", "IBM_High", "IBM_Close", cci_v);

        assert(cci_v.get_result().size() == 5031);
        assert(std::isnan(cci_v.get_result()[0]));
        assert(std::isnan(cci_v.get_result()[12]));
        assert(std::abs(cci_v.get_result()[14] - 30.3681) < 0.0001);
        assert(std::abs(cci_v.get_result()[20] - -178.37) < 0.001);
        assert(std::abs(cci_v.get_result()[5030] - -77.4585) < 0.0001);
        assert(std::abs(cci_v.get_result()[5026] - -127.358) < 0.001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_EntropyVisitor()  {

    std::cout << "\nTesting EntropyVisitor{  } ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456, 123457,
          123458, 123459, 123460, 123461, 123462, 123466, 123467, 123468,
          123469, 123470, 123471, 123472, 123473, 22, 23, 24, 25, 26, 27, 28
        };
    StlVecType<double>         close =
        { 1.80, 2.80, 1.90, 14.00, 1.10, 6.00, 13.00, 8.00, 9.00, 2.80, 1.90,
          4.30, 20.00, 1.85, 3.00, 34.00, 67.00, 23.00, 87.00, 9.00, 45.00,
          1.00, 11.00, 456.00, 34.00, 7.00, 7778.00, 5.00
        };
    MyDataFrame                 df;

    df.load_data(std::move(idx), std::make_pair("close", close));

    EntropyVisitor<double, unsigned long, 64>  e_v (5);

    df.single_act_visit<double>("close", e_v);

    assert(e_v.get_result().size() == 28);
    assert(std::isnan(e_v.get_result()[0]));
    assert(std::isnan(e_v.get_result()[3]));
    assert(std::isnan(e_v.get_result()[0]));
    assert(std::isnan(e_v.get_result()[7]));
    assert(std::abs(e_v.get_result()[10] - 1.98477) < 0.00001);
    assert(std::abs(e_v.get_result()[23] - 1.13643) < 0.00001);
    assert(std::abs(e_v.get_result()[21] - 1.66467) < 0.00001);
    assert(std::abs(e_v.get_result()[18] - 2.26252) < 0.0001);
    assert(std::abs(e_v.get_result()[26] - 0.863265) < 0.000001);
    assert(std::abs(e_v.get_result()[27] - 0.596666) < 0.000001);

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    StlVecType<ary_col_t>   ary_md_x  {
        { 1.0, 2.0, 1.0 }, { 2.0, 1.0, 3.0 }, { 3.0, 4.0, 2.0 },
        { 2.0, 1.0, 2.0 }, { 1.0, 3.0, 1.0 }, { 4.0, 2.0, 4.0 },
        { 2.0, 1.0, 3.0 }, { 3.0, 3.0, 2.0 }, { 1.0, 2.0, 1.0 },
        { 2.0, 4.0, 3.0 },
    };
    StlVecType<vec_col_t>   vec_md_x  {
        { 1.0, 2.0, 1.0 }, { 2.0, 1.0, 3.0 }, { 3.0, 4.0, 2.0 },
        { 2.0, 1.0, 2.0 }, { 1.0, 3.0, 1.0 }, { 4.0, 2.0, 4.0 },
        { 2.0, 1.0, 3.0 }, { 3.0, 3.0, 2.0 }, { 1.0, 2.0, 1.0 },
        { 2.0, 4.0, 3.0 },
    };

    df.load_column<ary_col_t>("ARY MD COL", std::move(ary_md_x),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC MD COL", std::move(vec_md_x),
                              nan_policy::dont_pad_with_nans);

    EntropyVisitor<ary_col_t, unsigned long, 64>    ary_e_v (4);
    EntropyVisitor<vec_col_t, unsigned long, 64>    vec_e_v (4);

    df.single_act_visit<ary_col_t>("ARY MD COL", ary_e_v);
    df.single_act_visit<vec_col_t>("VEC MD COL", vec_e_v);

    const auto  &ary_result { ary_e_v.get_result() };
    const auto  &vec_result { vec_e_v.get_result() };

    assert(ary_result.size() == 10);
    for (const auto &vec : ary_result)  {
        assert(vec.size() == dim);
    }
    assert(vec_result.size() == 10);
    for (const auto &vec : vec_result)  {
        assert(vec.size() == dim);
    }

    assert(std::isnan(ary_result[0][0]));
    assert(std::isnan(ary_result[0][2]));
    assert(std::isnan(ary_result[2][2]));
    assert(std::isnan(ary_result[2][2]));
    assert(std::isnan(ary_result[3][0]));
    assert(std::isnan(ary_result[3][1]));
    assert(std::abs(ary_result[6][1] - 1.76876) < 0.00001);
    assert(std::abs(ary_result[6][2] - 1.91606) < 0.00001);

    assert(std::isnan(vec_result[0][0]));
    assert(std::isnan(vec_result[0][2]));
    assert(std::isnan(vec_result[2][2]));
    assert(std::isnan(vec_result[3][0]));
    assert(std::isnan(vec_result[3][1]));
    assert(std::abs(vec_result[6][1] - 1.76876) < 0.00001);
    assert(std::abs(vec_result[6][2] - 1.91606) < 0.00001);
}

// -----------------------------------------------------------------------------

static void test_GarmanKlassVolVisitor()  {

    std::cout << "\nTesting GarmanKlassVolVisitor{  } ..." << std::endl;

    typedef StdDataFrame512<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);

        GarmanKlassVolVisitor<double, std::string, 512>  gkv_v;

        df.single_act_visit<double, double, double, double>
            ("IBM_Low", "IBM_High", "IBM_Open", "IBM_Close", gkv_v);

        assert(gkv_v.get_result().size() == 5031);
        assert(std::isnan(gkv_v.get_result()[0]));
        assert(std::isnan(gkv_v.get_result()[28]));
        assert(std::isnan(gkv_v.get_result()[29]));
        assert(std::abs(gkv_v.get_result()[30] - 0.392054) < 0.00001);
        assert(std::abs(gkv_v.get_result()[35] - 0.401494) < 0.00001);
        assert(std::abs(gkv_v.get_result()[5030] - 0.227894) < 0.00001);
        assert(std::abs(gkv_v.get_result()[5027] - 0.221514) < 0.00001);
        assert(std::abs(gkv_v.get_result()[5022] - 0.216817) < 0.00001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_YangZhangVolVisitor()  {

    std::cout << "\nTesting YangZhangVolVisitor{  } ..." << std::endl;

    MyDataFrame df;

    try  {
        std::ifstream   stream;

        stream.open("FORD.csv");
        df.read(stream, io_format::csv2);

        YangZhangVolVisitor<double, unsigned long, 64> yz_v;

        df.single_act_visit<double, double, double, double>
            ("FORD_Low", "FORD_High", "FORD_Open", "FORD_Close", yz_v);

        assert(yz_v.get_result().size() == 12265);
        assert(std::isnan(yz_v.get_result()[0]));
        assert(std::isnan(yz_v.get_result()[29]));
        assert(std::isnan(yz_v.get_result()[30]));
        assert(std::abs(yz_v.get_result()[31] - 0.170786) < 0.000001);
        assert(std::abs(yz_v.get_result()[36] - 0.182502) < 0.000001);
        assert(std::abs(yz_v.get_result()[12264] - 0.278925) < 0.000001);
        assert(std::abs(yz_v.get_result()[12261] - 0.277669) < 0.000001);
        assert(std::abs(yz_v.get_result()[12256] - 0.291269) < 0.000001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_no_index_writes()  {

    std::cout << "\nTesting no_index_writes ..." << std::endl;

    StlVecType<unsigned long>  ulgvec2 =
        { 123450, 123451, 123452, 123450, 123455, 123450, 123449,
          123450, 123451, 123450, 123452, 123450, 123455, 123450,
          123454, 123450, 123450, 123457, 123458, 123459, 123450,
          123441, 123442, 123432, 123450, 123450, 123435, 123450 };
    StlVecType<unsigned long>  xulgvec2 = ulgvec2;
    StlVecType<int>            intvec2 =
        { 1, 2, 3, 4, 5, 3, 7, 3, 9, 10, 3, 2, 3, 14,
          2, 2, 2, 3, 2, 3, 3, 3, 3, 3, 36, 2, 45, 2 };
    StlVecType<double>         xdblvec2 =
        { 1.2345, 2.2345, 3.2345, 4.2345, 5.2345, 3.0, 0.9999,
          10.0, 4.25, 0.009, 8.0, 2.2222, 3.3333,
          11.0, 5.25, 1.009, 2.111, 9.0, 3.2222, 4.3333,
          12.0, 6.25, 2.009, 3.111, 10.0, 4.2222, 5.3333 };
    StlVecType<double>         dblvec22 =
        { 0.998, 0.3456, 0.056, 0.15678, 0.00345, 0.923, 0.06743,
          0.1, 0.0056, 0.07865, 0.0111, 0.1002, -0.8888,
          0.14, 0.0456, 0.078654, -0.8999, 0.8002, -0.9888,
          0.2, 0.1056, 0.87865, -0.6999, 0.4111, 0.1902, -0.4888 };
    StlVecType<std::string>    strvec2 =
        { "4% of something", "Description 4/5", "This is bad",
          "3.4% of GDP", "Market drops", "Market pulls back",
          "$15 increase", "Running fast", "C++14 development",
          "Some explanation", "More strings", "Bonds vs. Equities",
          "Almost done", "XXXX04",
          "XXXX2", "XXXX3", "XXXX4", "XXXX4", "XXXX5", "XXXX6",
          "XXXX7", "XXXX10", "XXXX11", "XXXX02", "XXXX03" };
    StlVecType<bool>           boolvec =
        { true, true, true, false, false, true };

    MyDataFrame df;

    df.load_data(std::move(ulgvec2), std::make_pair("ul_col", xulgvec2));
    df.load_column("xint_col",
                   std::move(intvec2),
                   nan_policy::dont_pad_with_nans);
    df.load_column("str_col",
                   std::move(strvec2),
                   nan_policy::dont_pad_with_nans);
    df.load_column("dbl_col",
                   std::move(xdblvec2),
                   nan_policy::dont_pad_with_nans);
    df.load_column("dbl_col_2",
                   std::move(dblvec22),
                   nan_policy::dont_pad_with_nans);
    df.load_column("bool_col",
                   std::move(boolvec),
                   nan_policy::dont_pad_with_nans);

    df.write<std::ostream,
             int,
             unsigned long,
             double,
             bool,
             std::string>(std::cout, io_format::csv, { .precision = 6 });
    std::cout << std::endl;
    df.write<std::ostream,
             int,
             unsigned long,
             double,
             bool,
             std::string>(std::cout, io_format::csv,
                          { .precision = 6, .columns_only = true });
    std::cout << '\n' << std::endl;

    df.write<std::ostream,
             int,
             unsigned long,
             double,
             bool,
             std::string>(std::cout, io_format::csv2, { .precision = 6 });
    std::cout << std::endl;
    df.write<std::ostream,
             int,
             unsigned long,
             double,
             bool,
             std::string>(std::cout, io_format::csv2, { .columns_only = true });
    std::cout << '\n' << std::endl;

    df.write<std::ostream,
             int,
             unsigned long,
             double,
             bool,
             std::string>(std::cout, io_format::json);
    std::cout << std::endl;
    df.write<std::ostream,
             int,
             unsigned long,
             double,
             bool,
             std::string>(std::cout, io_format::json, { .columns_only = true });
}

// -----------------------------------------------------------------------------

static void test_no_index_reads()  {

    std::cout << "\nTesting no_index_reads ..." << std::endl;

    MyDataFrame df;
    MyDataFrame df2;
    MyDataFrame df3;

    try  {
        df.read("csv2_format_data.csv", io_format::csv2,
                { .columns_only = false });
        df.read("csv2_format_data_2.csv", io_format::csv2,
                { .columns_only = true });
        df.read("csv2_format_data_no_index.csv", io_format::csv2,
                { .columns_only = true });
        df.write<std::ostream,
                 int,
                 unsigned long,
                 double,
                 bool,
                 char,
                 unsigned char,
                 std::string>(std::cout, io_format::csv2);

        std::cout << '\n' << std::endl;
        df2.read("sample_data.csv", io_format::csv,
                 { .columns_only = false });
        df2.read("sample_data_2.csv", io_format::csv,
                 { .columns_only = true });
        df2.read("sample_data_no_index.csv", io_format::csv,
                 { .columns_only = true });
        df2.write<std::ostream,
                  int,
                  unsigned long,
                  double,
                  bool,
                  char,
                  unsigned char,
                  std::map<std::string, double>,
                  std::unordered_map<std::string, double>,
                  std::vector<std::string>,
                  std::set<double>,
                  std::set<std::string>,
                  std::vector<double>,
                  std::pair<std::string, double>,
                  std::pair<std::string, std::string>,
                  std::pair<double, double>,
                  std::string>(std::cout, io_format::csv2);

        std::cout << '\n' << std::endl;
        df3.read("sample_data.json", io_format::json,
                 { .columns_only = false });
        df3.read("sample_data_2.json", io_format::json,
                 { .columns_only = true });
        df3.read("sample_data_no_index.json", io_format::json,
                 { .columns_only = true });
        df3.write<std::ostream,
                  double,
                  char,
                  unsigned char,
                  std::string>(std::cout, io_format::csv2);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_KamaVisitor()  {

    std::cout << "\nTesting KamaVisitor{  } ..." << std::endl;

    typedef StdDataFrame512<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);

        KamaVisitor<double, std::string, 512>    k_v;

        df.single_act_visit<double>("IBM_Close", k_v);

        assert(k_v.get_result().size() == 5031);
        assert(std::isnan(k_v.get_result()[0]));
        assert(std::isnan(k_v.get_result()[8]));
        assert(std::isnan(k_v.get_result()[9]));
        assert(std::abs(k_v.get_result()[29] - 98.4321) < 0.0001);
        assert(std::abs(k_v.get_result()[34] - 95.7078) < 0.0001);
        assert(std::abs(k_v.get_result()[5030] - 112.438) < 0.001);
        assert(std::abs(k_v.get_result()[5026] - 118.829) < 0.001);
        assert(std::abs(k_v.get_result()[5021] - 125.937) < 0.001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_FisherTransVisitor()  {

    std::cout << "\nTesting FisherTransVisitor{  } ..." << std::endl;

    typedef StdDataFrame256<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);

        FisherTransVisitor<double, std::string, 256> ft_v;

        df.single_act_visit<double, double>("IBM_Low", "IBM_High", ft_v);

        assert(ft_v.get_result().size() == 5031);
        assert(std::isnan(ft_v.get_result()[0]));
        assert(std::isnan(ft_v.get_result()[7]));
        assert(ft_v.get_result()[8] == 0);
        assert(std::abs(ft_v.get_result()[29] - -1.47814) < 0.00001);
        assert(std::abs(ft_v.get_result()[34] - -2.12198) < 0.00001);
        assert(std::abs(ft_v.get_result()[5030] - -2.82683) < 0.00001);
        assert(std::abs(ft_v.get_result()[5026] - -2.12427) < 0.00001);
        assert(std::abs(ft_v.get_result()[5021] - -0.266774) < 0.000001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_PercentPriceOSCIVisitor()  {

    std::cout << "\nTesting PercentPriceOSCIVisitor{  } ..." << std::endl;

    typedef StdDataFrame512<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);

        PercentPriceOSCIVisitor<double, std::string, 512>    ppo_v;

        df.single_act_visit<double>("IBM_Close", ppo_v);

        assert(ppo_v.get_result().size() == 5031);
        assert(std::isnan(ppo_v.get_result()[0]));
        assert(std::isnan(ppo_v.get_result()[24]));
        assert(std::abs(ppo_v.get_result()[25] - -1.01156) < 0.00001);
        assert(std::abs(ppo_v.get_result()[29] - -1.63896) < 0.00001);
        assert(std::abs(ppo_v.get_result()[34] - -3.17651) < 0.00001);
        assert(std::abs(ppo_v.get_result()[5030] - -3.46821) < 0.00001);
        assert(std::abs(ppo_v.get_result()[5026] - -0.00785639) < 0.00001);
        assert(std::abs(ppo_v.get_result()[5021] - 1.69995) < 0.00001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_SlopeVisitor()  {

    std::cout << "\nTesting SlopeVisitor{  } ..." << std::endl;

    typedef StdDataFrame512<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);

        SlopeVisitor<double, std::string, 512>   s_v (10, true, true);

        df.single_act_visit<double>("IBM_Close", s_v);

        assert(s_v.get_result().size() == 5031);
        assert(std::isnan(s_v.get_result()[0]));
        assert(std::isnan(s_v.get_result()[9]));
        assert(std::abs(s_v.get_result()[10] - 4.64508) < 0.00001);
        assert(std::abs(s_v.get_result()[29] - -40.5718) < 0.0001);
        assert(std::abs(s_v.get_result()[34] - -47.07) < 0.001);
        assert(std::abs(s_v.get_result()[5030] - -54.9783) < 0.0001);
        assert(std::abs(s_v.get_result()[5026] - -56.2923) < 0.0001);
        assert(std::abs(s_v.get_result()[5021] - 19.341) < 0.001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_UltimateOSCIVisitor()  {

    std::cout << "\nTesting UltimateOSCIVisitor{  } ..." << std::endl;

    typedef StdDataFrame512<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);

        UltimateOSCIVisitor<double, std::string, 512> uo_v;

        df.single_act_visit<double, double, double>
            ("IBM_Low", "IBM_High", "IBM_Close", uo_v);

        assert(uo_v.get_result().size() == 5031);
        assert(std::isnan(uo_v.get_result()[0]));
        assert(std::isnan(uo_v.get_result()[26]));
        assert(std::abs(uo_v.get_result()[27] - 41.3509) < 0.0001);
        assert(std::abs(uo_v.get_result()[31] - 32.1768) < 0.0001);
        assert(std::abs(uo_v.get_result()[5030] - 45.076) < 0.001);
        assert(std::abs(uo_v.get_result()[5026] - 31.3935) < 0.0001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_shifting_column()  {

    std::cout << "\nTesting shifting columns ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466 };
    StlVecType<double>         d1 =
        { 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28 };
    MyDataFrame                 df;

    df.load_data(std::move(idx), std::make_pair("dbl_col", d1));

    df.load_column("dbl_col t-1",
                   df.shift<double>("dbl_col", 1, shift_policy::down));
    df.load_column("dbl_col t-2",
                   df.shift<double>("dbl_col", 2, shift_policy::down));
    df.load_column("dbl_col t-3",
                   df.shift<double>("dbl_col", 3, shift_policy::down));
    df.load_column("dbl_col t-4",
                   df.shift<double>("dbl_col", 4, shift_policy::down));
    df.load_column("dbl_col t-5",
                   df.shift<double>("dbl_col", 5, shift_policy::down));
    df.load_column("dbl_col t-6",
                   df.shift<double>("dbl_col", 6, shift_policy::down));
    df.load_column("dbl_col t-7",
                   df.shift<double>("dbl_col", 7, shift_policy::down));

    df.load_column("dbl_col t+1",
                   df.shift<double>("dbl_col", 1, shift_policy::up));
    df.load_column("dbl_col t+2",
                   df.shift<double>("dbl_col", 2, shift_policy::up));
    df.load_column("dbl_col t+3",
                   df.shift<double>("dbl_col", 3, shift_policy::up));
    df.load_column("dbl_col t+4",
                   df.shift<double>("dbl_col", 4, shift_policy::up));
    df.load_column("dbl_col t+5",
                   df.shift<double>("dbl_col", 5, shift_policy::up));
    df.load_column("dbl_col t+6",
                   df.shift<double>("dbl_col", 6, shift_policy::up));
    df.load_column("dbl_col t+7",
                   df.shift<double>("dbl_col", 7, shift_policy::up));

    df.write<std::ostream, double>(std::cout, io_format::csv2);
}

// -----------------------------------------------------------------------------

static void test_UlcerIndexVisitor()  {

    std::cout << "\nTesting UlcerIndexVisitor{  } ..." << std::endl;

    typedef StdDataFrame1024<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);

        UlcerIndexVisitor<double, std::string, 1024>  ui_v;

        df.single_act_visit<double>("IBM_Close", ui_v);

        assert(ui_v.get_result().size() == 5031);
        assert(std::isnan(ui_v.get_result()[0]));
        assert(std::isnan(ui_v.get_result()[12]));
        assert(ui_v.get_result()[13] == 0);
        assert(std::abs(ui_v.get_result()[27] - 6.10378) < 0.00001);
        assert(std::abs(ui_v.get_result()[31] - 8.48463) < 0.00001);
        assert(std::abs(ui_v.get_result()[5030] - 11.1348) < 0.0001);
        assert(std::abs(ui_v.get_result()[5026] - 7.98096) < 0.00001);

        UlcerIndexVisitor<double, std::string, 1024>  ui_v2 (14, false);

        df.single_act_visit<double>("IBM_Close", ui_v2);

        assert(ui_v2.get_result().size() == 5031);
        assert(std::isnan(ui_v2.get_result()[0]));
        assert(std::isnan(ui_v2.get_result()[12]));
        assert(ui_v2.get_result()[13] == 0);
        assert(std::abs(ui_v2.get_result()[27] - 1.6313) < 0.0001);
        assert(std::abs(ui_v2.get_result()[31] - 2.26761) < 0.00001);
        assert(std::abs(ui_v2.get_result()[5030] - 2.9759) < 0.0001);
        assert(std::abs(ui_v2.get_result()[5026] - 2.133) < 0.001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_RSXVisitor()  {

    std::cout << "\nTesting RSXVisitor{  } ..." << std::endl;

    typedef StdDataFrame1024<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);

        RSXVisitor<double, std::string, 1024> rsx_v;

        df.single_act_visit<double>("IBM_Close", rsx_v);

        assert(rsx_v.get_result().size() == 5031);
        assert(std::isnan(rsx_v.get_result()[0]));
        assert(std::isnan(rsx_v.get_result()[12]));
        assert(rsx_v.get_result()[13] == 0);
        assert(rsx_v.get_result()[14] == 50.0);
        assert(rsx_v.get_result()[26] == 50.0);
        assert(std::abs(rsx_v.get_result()[29] - 44.2103) < 0.0001);
        assert(std::abs(rsx_v.get_result()[34] - 37.4583) < 0.0001);
        assert(std::abs(rsx_v.get_result()[5030] - 21.0277) < 0.0001);
        assert(std::abs(rsx_v.get_result()[5026] - 31.1071) < 0.0001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_TTMTrendVisitor()  {

    std::cout << "\nTesting TTMTrendVisitor{  } ..." << std::endl;

    typedef StdDataFrame512<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("IBM.csv", io_format::csv2);

        TTMTrendVisitor<double, std::string, 512>    ttmt_v;

        df.single_act_visit<double, double, double>
            ("IBM_Low", "IBM_High", "IBM_Close", ttmt_v);

        assert(ttmt_v.get_result().size() == 5031);
        assert((! ttmt_v.get_result()[0]));
        assert((! ttmt_v.get_result()[8]));
        assert(ttmt_v.get_result()[9]);
        assert(ttmt_v.get_result()[13]);
        assert((! ttmt_v.get_result()[14]));
        assert(ttmt_v.get_result()[5030]);
        assert((! ttmt_v.get_result()[5027]));
        assert(ttmt_v.get_result()[5016]);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_ParabolicSARVisitor()  {

    std::cout << "\nTesting ParabolicSARVisitor{  } ..." << std::endl;

    typedef StdDataFrame256<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        ParabolicSARVisitor<double, std::string, 256>    psar_v;

        df.single_act_visit<double, double, double>
            ("IBM_Low", "IBM_High", "IBM_Close", psar_v);

        assert(psar_v.get_result().size() == 1721);
        assert((! psar_v.get_result()[0]));
        assert((psar_v.get_result()[2]));
        assert((psar_v.get_result()[3]));
        assert((psar_v.get_result()[26]));
        assert((! psar_v.get_result()[1720]));
        assert((! psar_v.get_result()[1718]));
        assert((psar_v.get_result()[1709]));

        assert(psar_v.get_longs().size() == 1721);
        assert(std::isnan(psar_v.get_longs()[0]));
        assert(std::isnan(psar_v.get_longs()[2]));
        assert(std::abs(psar_v.get_longs()[5] - 185.401) < 0.001);
        assert(std::abs(psar_v.get_longs()[11] - 183.86) < 0.01);
        assert(std::isnan(psar_v.get_longs()[18]));
        assert(std::isnan(psar_v.get_longs()[1720]));
        assert(std::abs(psar_v.get_longs()[1708] - 124.46) < 0.01);

        assert(psar_v.get_shorts().size() == 1721);
        assert(std::isnan(psar_v.get_shorts()[0]));
        assert(std::abs(psar_v.get_shorts()[2] - 187.4) < 0.1);
        assert(std::isnan(psar_v.get_shorts()[6]));
        assert(std::abs(psar_v.get_shorts()[7] - 190.35) < 0.01);
        assert(std::abs(psar_v.get_shorts()[1720] - 120.7) < 0.1);
        assert(std::isnan(psar_v.get_shorts()[1708]));

        assert(psar_v.get_acceleration_factors().size() == 1721);
        assert(psar_v.get_acceleration_factors()[0] == 0.02);
        assert(psar_v.get_acceleration_factors()[2] == 0.02);
        assert(psar_v.get_acceleration_factors()[15] == 0.02);
        assert(psar_v.get_acceleration_factors()[16] == 0.04);
        assert(psar_v.get_acceleration_factors()[1720] == 0.14);
        assert(std::abs(psar_v.get_acceleration_factors()[1718] - 0.12) < 0.01);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_EBSineWaveVisitor()  {

    std::cout << "\nTesting EBSineWaveVisitor{  } ..." << std::endl;

    typedef StdDataFrame256<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        EBSineWaveVisitor<double, std::string, 256>  ebsw_v;

        df.single_act_visit<double>("IBM_Close", ebsw_v);
        assert(ebsw_v.get_result().size() == 1721);
        assert(std::isnan(ebsw_v.get_result()[0]));
        assert(std::abs(ebsw_v.get_result()[5] - 0.964094) < 0.00001);
        assert(std::abs(ebsw_v.get_result()[14] - 0.530795) < 0.00001);
        assert(std::abs(ebsw_v.get_result()[25] - -0.989554) < 0.00001);
        assert(std::abs(ebsw_v.get_result()[1720] - -0.999425) < 0.00001);
        assert(std::abs(ebsw_v.get_result()[1712] - 0.690467) < 0.00001);
        assert(std::abs(ebsw_v.get_result()[1707] - 0.997981) < 0.00001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_EhlerSuperSmootherVisitor()  {

    std::cout << "\nTesting EhlerSuperSmootherVisitor{  } ..." << std::endl;

    typedef StdDataFrame256<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        // poles = 2
        //
        EhlerSuperSmootherVisitor<double, std::string, 256>  ssf_v2;
        // poles = 3
        //
        EhlerSuperSmootherVisitor<double, std::string, 256>  ssf_v3(3);

        df.single_act_visit<double>("IBM_Close", ssf_v2);
        df.single_act_visit<double>("IBM_Close", ssf_v3);

        assert(ssf_v2.get_result().size() == 1721);
        assert(ssf_v3.get_result().size() == 1721);

        assert(std::abs(ssf_v2.get_result()[0] - 185.53) < 0.01);
        assert(std::abs(ssf_v2.get_result()[5] - 188.117) < 0.001);
        assert(std::abs(ssf_v2.get_result()[14] - 185.497) < 0.001);
        assert(std::abs(ssf_v2.get_result()[25] - 174.736) < 0.001);
        assert(std::abs(ssf_v2.get_result()[1720] - 109.294) < 0.001);
        assert(std::abs(ssf_v2.get_result()[1712] - 123.43) < 0.01);
        assert(std::abs(ssf_v2.get_result()[1707] - 127.323) < 0.001);

        assert(std::abs(ssf_v3.get_result()[0] - 185.53) < 0.01);
        assert(std::abs(ssf_v3.get_result()[5] - 186.159) < 0.001);
        assert(std::abs(ssf_v3.get_result()[14] - 186.681) < 0.001);
        assert(std::abs(ssf_v3.get_result()[25] - 174.294) < 0.001);
        assert(std::abs(ssf_v3.get_result()[1720] - 109.187) < 0.001);
        assert(std::abs(ssf_v3.get_result()[1712] - 124.31) < 0.01);
        assert(std::abs(ssf_v3.get_result()[1707] - 127.603) < 0.001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_VarIdxDynAvgVisitor()  {

    std::cout << "\nTesting VarIdxDynAvgVisitor{  } ..." << std::endl;

    typedef StdDataFrame256<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        VarIdxDynAvgVisitor<double, std::string, 256>    vidya_v;

        df.single_act_visit<double>("IBM_Close", vidya_v);

        assert(vidya_v.get_result().size() == 1721);
        assert(std::isnan(vidya_v.get_result()[0]));
        assert(std::isnan(vidya_v.get_result()[12]));
        assert(std::isnan(vidya_v.get_result()[13]));
        assert(std::abs(vidya_v.get_result()[14] - 182.257) < 0.001);
        assert(std::abs(vidya_v.get_result()[21] - 180.407) < 0.001);
        assert(std::abs(vidya_v.get_result()[31] - 179.303) < 0.001);
        assert(std::abs(vidya_v.get_result()[1720] - 118.962) < 0.001);
        assert(std::abs(vidya_v.get_result()[1712] - 123.811) < 0.001);
        assert(std::abs(vidya_v.get_result()[1707] - 123.712) < 0.001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_AbsVisitor()  {

    std::cout << "\nTesting AbsVisitor{ } ..." << std::endl;

    MyDataFrame df;

    StlVecType<unsigned long>  idxvec =
        { 1UL, 2UL, 3UL, 10UL, 5UL, 7UL, 8UL, 12UL, 9UL, 12UL, 10UL, 13UL,
          10UL, 15UL, 14UL };
    StlVecType<double>         dblvec =
        { 0.0, -15.0, 14.0, 15.0, -1.0, 12.0, 11.0, -8.0, 15.0, 6.0, -1,
          4.0, 14.0, 14.0, -20.0 };
    StlVecType<int>            intvec =
        { -1, 2, 3, 4, 5, 8, -6, 7, 11, -14, 9, -3, -5, -4, 9 };
    StlVecType<std::string>    strvec =
        { "zz", "bb", "zz", "ww", "ee", "ff", "gg", "zz", "ii", "jj", "kk",
          "ll", "mm", "ee", "" };

    df.load_data(std::move(idxvec),
                 std::make_pair("dbl_col", dblvec),
                 std::make_pair("int_col", intvec),
                 std::make_pair("str_col", strvec));

    AbsVisitor<double>  abs_v;
    AbsVisitor<int>     abs_v_int;
    auto                result =
        df.visit<double>("dbl_col", abs_v).get_result();
    auto                result_int =
        df.single_act_visit<int>("int_col", abs_v_int).get_result();

    assert(result == 5);
    assert(result_int == 6);

    StlVecType<double> abs_dblvec =
        { 0.0, 15.0, 14.0, 15.0, 1.0, 12.0, 11.0, 8.0, 15.0, 6.0, 1,
          4.0, 14.0, 14.0, 20.0 };
    StlVecType<int>    abs_intvec =
        { 1, 2, 3, 4, 5, 8, 6, 7, 11, 14, 9, 3, 5, 4, 9 };

    assert((df.get_column<double>("dbl_col") == abs_dblvec));
    assert((df.get_column<int>("int_col") == abs_intvec));

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3 };

    using ary_col_t = std::array<double, dim>;
    using vec_col_t = std::vector<double>;

    StlVecType<ary_col_t>   ary_col  {
        { 1.0, 2.0, -1.0 }, { 2.0, -1.0, 3.0 }, { 3.0, 4.0, 2.0 },
        { 2.0, 1.0, 2.0 }, { -1.0, -3.0, -1.0 }, { 4.0, 2.0, 4.0 },
        { 2.0, 1.0, 3.0 }, { 3.0, 3.0, 2.0 }, { -1.0, -2.0, 1.0 },
        { 2.0, 4.0, 3.0 },
    };
    StlVecType<vec_col_t>   vec_col  {
        { 1.0, 2.0, -1.0 }, { 2.0, -1.0, 3.0 }, { 3.0, 4.0, 2.0 },
        { 2.0, 1.0, 2.0 }, { -1.0, -3.0, -1.0 }, { 4.0, 2.0, 4.0 },
        { 2.0, 1.0, 3.0 }, { 3.0, 3.0, 2.0 }, { -1.0, -2.0, 1.0 },
        { 2.0, 4.0, 3.0 },
    };

    df.load_column<ary_col_t>("ARY COL", std::move(ary_col),
                              nan_policy::dont_pad_with_nans);
    df.load_column<vec_col_t>("VEC COL", std::move(vec_col),
                              nan_policy::dont_pad_with_nans);

    AbsVisitor<ary_col_t>   ary_abs;
    AbsVisitor<vec_col_t>   vec_abs;

    df.visit<ary_col_t>("ARY COL", ary_abs);
    df.single_act_visit<vec_col_t>("VEC COL", vec_abs);

    const auto  &vec_md_ref { df.get_column<vec_col_t>("VEC COL") };
    const auto  &ary_md_ref { df.get_column<ary_col_t>("ARY COL") };

    assert(vec_abs.get_result() == 7);
    assert(ary_abs.get_result() == 7);

    for (const auto &vec : vec_md_ref)
        for (const auto val : vec)
            assert(val >= 0.0);
    for (const auto &ary : ary_md_ref)
        for (const auto val : ary)
            assert(val >= 0.0);
}

// -----------------------------------------------------------------------------

static void test_PivotPointSRVisitor()  {

    std::cout << "\nTesting PivotPointSRVisitor{  } ..." << std::endl;

    typedef StdDataFrame256<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        PivotPointSRVisitor<double, std::string, 256>    ppsr_v;

        df.single_act_visit<double, double, double>
            ("IBM_Low", "IBM_High", "IBM_Close", ppsr_v);

        assert(ppsr_v.get_result().size() == 1721);
        assert(std::abs(ppsr_v.get_result()[0] - 186.043) < 0.001);
        assert(std::abs(ppsr_v.get_result()[5] - 187.81) < 0.01);
        assert(std::abs(ppsr_v.get_result()[14] - 182.387) < 0.001);
        assert(std::abs(ppsr_v.get_result()[25] - 176.627) < 0.001);
        assert(std::abs(ppsr_v.get_result()[1720] - 110.403) < 0.001);
        assert(std::abs(ppsr_v.get_result()[1712] - 118.12) < 0.01);
        assert(std::abs(ppsr_v.get_result()[1707] - 125.57) < 0.01);

        assert(ppsr_v.get_resist_1().size() == 1721);
        assert(std::abs(ppsr_v.get_resist_1()[0] - 186.887) < 0.001);
        assert(std::abs(ppsr_v.get_resist_1()[5] - 189.07) < 0.01);
        assert(std::abs(ppsr_v.get_resist_1()[14] - 184.063) < 0.001);
        assert(std::abs(ppsr_v.get_resist_1()[25] - 178.183) < 0.001);
        assert(std::abs(ppsr_v.get_resist_1()[1720] - 113.057) < 0.001);
        assert(std::abs(ppsr_v.get_resist_1()[1712] - 119.4) < 0.01);
        assert(std::abs(ppsr_v.get_resist_1()[1707] - 126.68) < 0.01);

        assert(ppsr_v.get_support_1().size() == 1721);
        assert(std::abs(ppsr_v.get_support_1()[0] - 184.687) < 0.001);
        assert(std::abs(ppsr_v.get_support_1()[5] - 186.12) < 0.01);
        assert(std::abs(ppsr_v.get_support_1()[14] - 181.053) < 0.001);
        assert(std::abs(ppsr_v.get_support_1()[25] - 175.693) < 0.001);
        assert(std::abs(ppsr_v.get_support_1()[1720] - 109.007) < 0.001);
        assert(std::abs(ppsr_v.get_support_1()[1712] - 116.09) < 0.01);
        assert(std::abs(ppsr_v.get_support_1()[1707] - 123.99) < 0.01);

        assert(ppsr_v.get_resist_2().size() == 1721);
        assert(std::abs(ppsr_v.get_resist_2()[0] - 188.243) < 0.001);
        assert(std::abs(ppsr_v.get_resist_2()[5] - 190.76) < 0.01);
        assert(std::abs(ppsr_v.get_resist_2()[14] - 185.397) < 0.001);
        assert(std::abs(ppsr_v.get_resist_2()[25] - 179.117) < 0.001);
        assert(std::abs(ppsr_v.get_resist_2()[1720] - 114.453) < 0.001);
        assert(std::abs(ppsr_v.get_resist_2()[1712] - 121.43) < 0.01);
        assert(std::abs(ppsr_v.get_resist_2()[1707] - 128.26) < 0.01);

        assert(ppsr_v.get_support_2().size() == 1721);
        assert(std::abs(ppsr_v.get_support_2()[0] - 183.843) < 0.001);
        assert(std::abs(ppsr_v.get_support_2()[5] - 184.86) < 0.01);
        assert(std::abs(ppsr_v.get_support_2()[14] - 179.377) < 0.001);
        assert(std::abs(ppsr_v.get_support_2()[25] - 174.137) < 0.001);
        assert(std::abs(ppsr_v.get_support_2()[1720] - 106.353) < 0.001);
        assert(std::abs(ppsr_v.get_support_2()[1712] - 114.81) < 0.01);
        assert(std::abs(ppsr_v.get_support_2()[1707] - 122.88) < 0.01);

        assert(ppsr_v.get_resist_3().size() == 1721);
        assert(std::abs(ppsr_v.get_resist_3()[0] - 189.087) < 0.001);
        assert(std::abs(ppsr_v.get_resist_3()[5] - 192.02) < 0.01);
        assert(std::abs(ppsr_v.get_resist_3()[14] - 187.073) < 0.001);
        assert(std::abs(ppsr_v.get_resist_3()[25] - 180.673) < 0.001);
        assert(std::abs(ppsr_v.get_resist_3()[1720] - 117.107) < 0.001);
        assert(std::abs(ppsr_v.get_resist_3()[1712] - 122.71) < 0.01);
        assert(std::abs(ppsr_v.get_resist_3()[1707] - 129.37) < 0.01);

        assert(ppsr_v.get_support_3().size() == 1721);
        assert(std::abs(ppsr_v.get_support_3()[0] - 182.487) < 0.001);
        assert(std::abs(ppsr_v.get_support_3()[5] - 183.17) < 0.01);
        assert(std::abs(ppsr_v.get_support_3()[14] - 178.043) < 0.001);
        assert(std::abs(ppsr_v.get_support_3()[25] - 173.203) < 0.001);
        assert(std::abs(ppsr_v.get_support_3()[1720] - 104.957) < 0.001);
        assert(std::abs(ppsr_v.get_support_3()[1712] - 112.78) < 0.01);
        assert(std::abs(ppsr_v.get_support_3()[1707] - 121.3) < 0.01);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_AvgDirMovIdxVisitor()  {

    std::cout << "\nTesting AvgDirMovIdxVisitor{  } ..." << std::endl;

    typedef StdDataFrame256<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        adx_v<double, std::string, 256>  adx_v (3, 4);

        df.single_act_visit<double, double, double>
            ("IBM_Low", "IBM_High", "IBM_Close", adx_v);

        assert(adx_v.get_result().size() == 1721);
        assert(std::isnan(adx_v.get_result()[0]));
        assert(std::abs(adx_v.get_result()[10] - 0.633384) < 0.00001);
        assert(std::abs(adx_v.get_result()[14] - 0.669804) < 0.000001);
        assert(std::abs(adx_v.get_result()[25] - 0.583818) < 0.000001);
        assert(std::abs(adx_v.get_result()[1720] - 0.620307) < 0.000001);
        assert(std::abs(adx_v.get_result()[1712] - 0.586069) < 0.000001);
        assert(std::abs(adx_v.get_result()[1707] - 0.399423) < 0.000001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_HoltWinterChannelVisitor()  {

    std::cout << "\nTesting HoltWinterChannelVisitor{  } ..." << std::endl;

    typedef StdDataFrame256<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        hwc_v<double, std::string, 256>  hwc;

        df.single_act_visit<double>("IBM_Close", hwc);

        assert(hwc.get_result().size() == 1721);
        assert(std::abs(hwc.get_result()[0] - 185.53) < 0.001);
        assert(std::abs(hwc.get_result()[5] - 187.349) < 0.001);
        assert(std::abs(hwc.get_result()[14] - 186.534) < 0.001);
        assert(std::abs(hwc.get_result()[25] - 171.785) < 0.001);
        assert(std::abs(hwc.get_result()[1720] - 111.435) < 0.001);
        assert(std::abs(hwc.get_result()[1712] - 126.602) < 0.001);
        assert(std::abs(hwc.get_result()[1707] - 126.443) < 0.001);

        assert(hwc.get_upper_band().size() == 1721);
        assert(std::abs(hwc.get_upper_band()[0] - 185.53) < 0.001);
        assert(std::abs(hwc.get_upper_band()[5] - 188.322) < 0.001);
        assert(std::abs(hwc.get_upper_band()[14] - 187.683) < 0.001);
        assert(std::abs(hwc.get_upper_band()[25] - 174.518) < 0.001);
        assert(std::abs(hwc.get_upper_band()[1720] - 117.324) < 0.001);
        assert(std::abs(hwc.get_upper_band()[1712] - 129.354) < 0.001);
        assert(std::abs(hwc.get_upper_band()[1707] - 129.713) < 0.001);

        assert(hwc.get_lower_band().size() == 1721);
        assert(std::abs(hwc.get_lower_band()[0] - 185.53) < 0.001);
        assert(std::abs(hwc.get_lower_band()[5] - 186.375) < 0.001);
        assert(std::abs(hwc.get_lower_band()[14] - 185.386) < 0.001);
        assert(std::abs(hwc.get_lower_band()[25] - 169.053) < 0.001);
        assert(std::abs(hwc.get_lower_band()[1720] - 105.545) < 0.001);
        assert(std::abs(hwc.get_lower_band()[1712] - 123.851) < 0.001);
        assert(std::abs(hwc.get_lower_band()[1707] - 123.173) < 0.001);

        assert(hwc.get_pct_diff().size() == 1721);
        assert(std::isnan(hwc.get_pct_diff()[0]));
        assert(std::isnan(hwc.get_pct_diff()[2]));
        assert(std::abs(hwc.get_pct_diff()[5] - 0.516164) < 0.00001);
        assert(std::abs(hwc.get_pct_diff()[14] - -1.15602) < 0.00001);
        assert(std::abs(hwc.get_pct_diff()[25] - 1.50004) < 0.00001);
        assert(std::abs(hwc.get_pct_diff()[1720] - 0.51913) < 0.00001);
        assert(std::abs(hwc.get_pct_diff()[1712] - -1.17764) < 0.00001);
        assert(std::abs(hwc.get_pct_diff()[1707] - 0.294638) < 0.00001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_HeikinAshiCndlVisitor()  {

    std::cout << "\nTesting HeikinAshiCndlVisitor{  } ..." << std::endl;

    typedef StdDataFrame64<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        ha_cdl_v<double, std::string, 64>  ha;

        df.single_act_visit<double, double, double, double>
            ("IBM_Low", "IBM_High", "IBM_Open", "IBM_Close", ha);

        assert(ha.get_result().size() == 1721);
        assert(std::abs(ha.get_result()[0] - 186.335) < 0.001);
        assert(std::abs(ha.get_result()[10] - 188.02) < 0.001);
        assert(std::abs(ha.get_result()[14] - 182.147) < 0.001);
        assert(std::abs(ha.get_result()[25] - 176.38) < 0.001);
        assert(std::abs(ha.get_result()[1720] - 109.778) < 0.001);
        assert(std::abs(ha.get_result()[1712] - 118.54) < 0.001);
        assert(std::abs(ha.get_result()[1707] - 125.82) < 0.001);

        assert(ha.get_open().size() == 1721);
        assert(std::abs(ha.get_open()[0] - 186.37) < 0.001);
        assert(std::abs(ha.get_open()[10] - 186.432) < 0.001);
        assert(std::abs(ha.get_open()[14] - 185.131) < 0.001);
        assert(std::abs(ha.get_open()[25] - 174.113) < 0.001);
        assert(std::abs(ha.get_open()[1720] - 109.256) < 0.001);
        assert(std::abs(ha.get_open()[1712] - 125.839) < 0.001);
        assert(std::abs(ha.get_open()[1707] - 128.034) < 0.001);

        assert(ha.get_high().size() == 1721);
        assert(std::abs(ha.get_high()[0] - 187.4) < 0.001);
        assert(std::abs(ha.get_high()[10] - 188.99) < 0.01);
        assert(std::abs(ha.get_high()[14] - 185.131) < 0.001);
        assert(std::abs(ha.get_high()[25] - 177.56) < 0.001);
        assert(std::abs(ha.get_high()[1720] - 111.8) < 0.001);
        assert(std::abs(ha.get_high()[1712] - 125.839) < 0.001);
        assert(std::abs(ha.get_high()[1707] - 128.034) < 0.001);

        assert(ha.get_low().size() == 1721);
        assert(std::abs(ha.get_low()[0] - 185.2) < 0.001);
        assert(std::abs(ha.get_low()[10] - 186.432) < 0.001);
        assert(std::abs(ha.get_low()[14] - 180.71) < 0.001);
        assert(std::abs(ha.get_low()[25] - 174.113) < 0.001);
        assert(std::abs(ha.get_low()[1720] - 107.75) < 0.001);
        assert(std::abs(ha.get_low()[1712] - 116.84) < 0.001);
        assert(std::abs(ha.get_low()[1707] - 124.46) < 0.001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_FastFourierTransVisitor()  {

    std::cout << "\nTesting FastFourierTransVisitor{  } ..." << std::endl;

    using cx = std::complex<double>;

    StlVecType<unsigned long>  idxvec =
        { 1UL, 2UL, 3UL, 10UL, 5UL, 7UL, 8UL, 12UL };
    StlVecType<double>         dblvec = { 1, 1, 1, 1, 0, 0, 0, 0 };
    StlVecType<std::string>    strvec =
        { "11", "22", "33", "44", "55", "66", "-77", "88" };
    StlVecType<cx>             cplxvec =
        { cx(0, 0), cx(1, 1), cx(3, 3), cx(4, 4),
          cx(4, 4), cx(3, 3), cx(1, 1) };

    MyDataFrame df;

    df.load_data(std::move(idxvec),
                 std::make_pair("str_col", strvec),
                 std::make_pair("dbl_col", dblvec));
    df.load_column("cplx_col", cplxvec, nan_policy::dont_pad_with_nans);

    fft_v<double, unsigned long, 64>   fft;

    df.single_act_visit<double>("dbl_col", fft);

    for (auto citer : fft.get_result())
        std::cout << citer << " | ";
    std::cout << std::endl;
    df.load_column("FFT int col", fft.get_result(),
                   nan_policy::dont_pad_with_nans);

    fft_v<std::complex<double>, unsigned long, 64> i_fft (true);

    df.single_act_visit<std::complex<double>>("FFT int col", i_fft);

    for (auto citer : i_fft.get_result())
        std::cout << citer << " | ";
    std::cout << std::endl;

    // The case of size is not a power of 2
    //
    fft_v<cx, unsigned long, 64>   fft_cx;

    df.single_act_visit<cx>("cplx_col", fft_cx);

    for (auto citer : fft_cx.get_result())
        std::cout << citer << " | ";
    std::cout << std::endl;
    df.load_column("FFT int col 2", fft_cx.get_result(),
                   nan_policy::dont_pad_with_nans);

    fft_v<cx, unsigned long, 64>   i_fft2 (true);

    df.single_act_visit<std::complex<double>>("FFT int col 2", i_fft2);

    for (auto citer : i_fft2.get_result())
        std::cout << citer << " | ";
    std::cout << std::endl;

    try  {
        typedef StdDataFrame64<std::string> StrDataFrame;

        StrDataFrame    df2;

        df2.read("SHORT_IBM.csv", io_format::csv2);

        fft_v<double, std::string, 64>  fft2;

        df2.single_act_visit<double>("IBM_Close", fft2);
        df2.load_column("FFT Close", fft2.get_result());

        fft_v<cx, std::string, 64>   i_fft2_2 (true);

        df2.single_act_visit<cx>("FFT Close", i_fft2_2);

        // for (auto citer : i_fft2_2.get_result())
        //     std::cout << citer << ", ";
        // std::cout << std::endl;
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }

    // Now multidimensional data
    //
    constexpr std::size_t   dim { 3};

    using col_t = std::array<double, dim>;

    auto    naive_dft =
        [](const std::vector<double> &input)
            -> std::vector<std::complex<double>>  {
            const std::size_t                   col_s { input.size() };
            std::vector<std::complex<double>>   result (col_s);

            for (std::size_t k = 0; k < col_s; ++k)  {
                result[k] = { 0.0, 0.0 };
                for (std::size_t n = 0; n < col_s; ++n)  {
                    const double    angle =
                        -2.0 * M_PI * double(k) * double(n) / double(col_s);

                    result[k] +=
                        input[n] *
                        std::complex<double>(std::cos(angle), std::sin(angle));
                }
            }

            return (result);
        };

    const std::size_t               col_s = df.get_index().size();
    StlVecType<col_t>               multi_dimen_col(col_s);
    StlVecType<std::vector<double>> scalar_channels(dim);

    for (std::size_t d { 0 }; d < dim; ++d)
        scalar_channels[d].resize(col_s);
    for (std::size_t n { 0 }; n < col_s; ++n)  {
        for (std::size_t d { 0 }; d < dim; ++d)  {
            const double    val =
                std::sin(2.0 * M_PI * double(d + 1) * double(n) / double(dim));

            multi_dimen_col[n][d] = val;
            scalar_channels[d][n] = val;
        }
    }
    df.load_column<col_t>("multi_dimen_col", std::move(multi_dimen_col));

    fft_v<col_t, unsigned long, 64> md_fft;

    df.single_act_visit<col_t>("multi_dimen_col", md_fft);

    const auto  &md_result { md_fft.get_result() };

    assert(md_result.rows() == 8);
    assert(md_result.cols() == 3);
    for (long c { 0 }; c < md_result.cols(); ++c)  {
        const auto  expected = naive_dft(scalar_channels[c]);

        for (long r { 0 }; r < md_result.rows(); ++r)  {
            assert(std::fabs(md_result(r, c).real() -
                             expected[r].real()) < 0.00001);
            assert(std::fabs(md_result(r, c).imag() -
                             expected[r].imag()) < 0.00001);
        }
    }
}

// -----------------------------------------------------------------------------

static void test_CenterOfGravityVisitor()  {

    std::cout << "\nTesting CenterOfGravityVisitor{  } ..." << std::endl;

    typedef StdDataFrame64<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        cog_v<double, std::string, 64>  cog;

        df.single_act_visit<double>("IBM_Close", cog);

        assert(cog.get_result().size() == 1721);
        assert(std::isnan(cog.get_result()[0]));
        assert(std::isnan(cog.get_result()[8]));
        assert(std::abs(cog.get_result()[10] - -5.4998) < 0.0001);
        assert(std::abs(cog.get_result()[14] - -5.51127) < 0.0001);
        assert(std::abs(cog.get_result()[25] - -5.51401) < 0.0001);
        assert(std::abs(cog.get_result()[1720] - -5.60765) < 0.0001);
        assert(std::abs(cog.get_result()[1712] - -5.54681) < 0.0001);
        assert(std::abs(cog.get_result()[1707] - -5.44354) < 0.0001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_ArnaudLegouxMAVisitor()  {

    std::cout << "\nTesting ArnaudLegouxMAVisitor{  } ..." << std::endl;

    typedef StdDataFrame64<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        alma_v<double, std::string, 64> alma;

        df.single_act_visit<double>("IBM_Close", alma);

        assert(alma.get_result().size() == 1721);
        assert(std::isnan(alma.get_result()[0]));
        assert(std::isnan(alma.get_result()[9]));
        assert(std::abs(alma.get_result()[10] - 186.831) < 0.001);
        assert(std::abs(alma.get_result()[14] - 185.908) < 0.001);
        assert(std::abs(alma.get_result()[25] - 174.693) < 0.001);
        assert(std::abs(alma.get_result()[1720] - 109.636) < 0.001);
        assert(std::abs(alma.get_result()[1712] - 123.938) < 0.001);
        assert(std::abs(alma.get_result()[1707] - 127.25) < 0.01);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_RateOfChangeVisitor()  {

    std::cout << "\nTesting RateOfChangeVisitor{  } ..." << std::endl;

    typedef StdDataFrame64<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        roc_v<double, std::string, 64>  roc (10); // 10 period rate of change

        df.single_act_visit<double>("IBM_Close", roc);

        assert(roc.get_result().size() == 1721);
        assert(std::isnan(roc.get_result()[0]));
        assert(std::isnan(roc.get_result()[9]));
        assert(std::abs(roc.get_result()[10] - 0.0174096) < 0.000001);
        assert(std::abs(roc.get_result()[14] - -0.0278768) < 0.000001);
        assert(std::abs(roc.get_result()[25] - -0.0133044) < 0.000001);
        assert(std::abs(roc.get_result()[1720] - -0.113317) < 0.00001);
        assert(std::abs(roc.get_result()[1712] - -0.0377142) < 0.000001);
        assert(std::abs(roc.get_result()[1707] - 0.0343972) < 0.000001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_AccumDistVisitor()  {

    std::cout << "\nTesting AccumDistVisitor{  } ..." << std::endl;

    typedef StdDataFrame64<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        ad_v<double, std::string, 64>   ad;

        std::future<ad_v<double, std::string, 64> &>   fut =
            df.single_act_visit_async<double, double, double, double, long>
            ("IBM_Low", "IBM_High", "IBM_Open", "IBM_Close", "IBM_Volume", ad);

        fut.get();
        assert(ad.get_result().size() == 1721);
        assert(std::abs(ad.get_result()[0] - -3471893.994401) < 0.00001);
        assert(std::abs(ad.get_result()[10] - -3089366.572853) < 0.00001);
        assert(std::abs(ad.get_result()[14] - 3190895.313251) < 0.00001);
        assert(std::abs(ad.get_result()[25] - -4599921.087384) < 0.00001);
        assert(std::abs(ad.get_result()[1720] - -70588883.462685) < 0.00001);
        assert(std::abs(ad.get_result()[1712] - -61812361.976164) < 0.00001);
        assert(std::abs(ad.get_result()[1707] - -47503851.035966) < 0.00001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_ChaikinMoneyFlowVisitor()  {

    std::cout << "\nTesting ChaikinMoneyFlowVisitor{  } ..." << std::endl;

    typedef StdDataFrame64<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        cmf_v<double, std::string, 64>  cmf;

        std::future<cmf_v<double, std::string, 64> &>   fut =
            df.single_act_visit_async<double, double, double, double, long>
            ("IBM_Low", "IBM_High", "IBM_Open", "IBM_Close", "IBM_Volume", cmf);

        fut.get();
        assert(cmf.get_result().size() == 1721);
        assert(std::isnan(cmf.get_result()[0]));
        assert(std::isnan(cmf.get_result()[19]));
        assert(std::abs(cmf.get_result()[20] - -0.0404048) < 0.00001);
        assert(std::abs(cmf.get_result()[24] - -0.0674374) < 0.00001);
        assert(std::abs(cmf.get_result()[25] - -0.0201182) < 0.00001);
        assert(std::abs(cmf.get_result()[1720] - -0.195288) < 0.00001);
        assert(std::abs(cmf.get_result()[1712] - -0.175841) < 0.00001);
        assert(std::abs(cmf.get_result()[1707] - -0.0827408) < 0.00001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_VertHorizFilterVisitor()  {

    std::cout << "\nTesting VertHorizFilterVisitor{  } ..." << std::endl;

    typedef StdDataFrame64<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        vhf_v<double, std::string, 64>  vhf;

        df.single_act_visit<double>("IBM_Close", vhf);

        assert(vhf.get_result().size() == 1721);
        assert(std::isnan(vhf.get_result()[0]));
        assert(std::isnan(vhf.get_result()[27]));
        assert(std::abs(vhf.get_result()[28] - 0.385992) < 0.000001);
        assert(std::abs(vhf.get_result()[30] - 0.371847) < 0.000001);
        assert(std::abs(vhf.get_result()[35] - 0.417574) < 0.000001);
        assert(std::abs(vhf.get_result()[1720] - 0.450244) < 0.00001);
        assert(std::abs(vhf.get_result()[1712] - 0.301387) < 0.000001);
        assert(std::abs(vhf.get_result()[1707] - 0.297249) < 0.000001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_OnBalanceVolumeVisitor()  {

    std::cout << "\nTesting OnBalanceVolumeVisitor{  } ..." << std::endl;

    typedef StdDataFrame64<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        obv_v<double, std::string, 64>  obv;

        std::future<obv_v<double, std::string, 64> &>   fut =
            df.single_act_visit_async<double, long>
            ("IBM_Close", "IBM_Volume", obv);

        fut.get();
        assert(obv.get_result().size() == 1721);
        assert(std::abs(obv.get_result()[0] - 4546500) < 0.001);
        assert(std::abs(obv.get_result()[19] - -21855500) < 0.001);
        assert(std::abs(obv.get_result()[20] - -27048900) < 0.001);
        assert(std::abs(obv.get_result()[24] - -29581000) < 0.001);
        assert(std::abs(obv.get_result()[25] - -24888100) < 0.001);
        assert(std::abs(obv.get_result()[1720] - -18817000) < 0.001);
        assert(std::abs(obv.get_result()[1712] - -12925800) < 0.001);
        assert(std::abs(obv.get_result()[1707] - 10998800) < 0.001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_TrueRangeVisitor()  {

    std::cout << "\nTesting TrueRangeVisitor{  } ..." << std::endl;

    typedef StdDataFrame64<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        TrueRangeVisitor<double, std::string, 64>   tr;

        std::future<TrueRangeVisitor<double, std::string, 64> &>    fut =
            df.single_act_visit_async<double, double, double>
            ("IBM_Low", "IBM_High", "IBM_Close", tr);

        fut.get();

        assert(tr.get_result().size() == 1721);
        assert(std::abs(tr.get_result()[0] - 2.2) < 0.0001);
        assert(std::abs(tr.get_result()[12] - 2.8906) < 0.0001);
        assert(std::abs(tr.get_result()[19] - 2.8988) < 0.0001);
        assert(std::abs(tr.get_result()[20] - 2.8429) < 0.0001);
        assert(std::abs(tr.get_result()[24] - 2.5409) < 0.0001);
        assert(std::abs(tr.get_result()[25] - 2.5886) < 0.0001);
        assert(std::abs(tr.get_result()[1720] - 3.4109) < 0.0001);
        assert(std::abs(tr.get_result()[1712] - 3.6414) < 0.0001);
        assert(std::abs(tr.get_result()[1707] - 3.5273) < 0.0001);

        TrueRangeVisitor<double, std::string, 64>   tr2 (true, 14, true);

        std::future<TrueRangeVisitor<double, std::string, 64> &>    fut2 =
            df.single_act_visit_async<double, double, double>
            ("IBM_Low", "IBM_High", "IBM_Close", tr2);

        fut2.get();

        assert(tr2.get_result().size() == 1721);
        assert(std::abs(tr2.get_result()[0] - 1.1858) < 0.0001);
        assert(std::abs(tr2.get_result()[12] - 1.534) < 0.0001);
        assert(std::abs(tr2.get_result()[19] - 1.6344) < 0.0001);
        assert(std::abs(tr2.get_result()[20] - 1.609) < 0.0001);
        assert(std::abs(tr2.get_result()[24] - 1.4547) < 0.0001);
        assert(std::abs(tr2.get_result()[25] - 1.4604) < 0.0001);
        assert(std::abs(tr2.get_result()[1720] - 3.0547) < 0.0001);
        assert(std::abs(tr2.get_result()[1712] - 3.1025) < 0.0001);
        assert(std::abs(tr2.get_result()[1707] - 2.8196) < 0.0001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_DecayVisitor()  {

    std::cout << "\nTesting DecayVisitor{  } ..." << std::endl;

    typedef StdDataFrame64<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        DecayVisitor<double, std::string, 64>  decay(5, true);

        df.single_act_visit<double>("IBM_Close", decay);

        assert(decay.get_result().size() == 1721);
        assert(std::abs(decay.get_result()[0] - 185.53) < 0.01);
        assert(std::abs(decay.get_result()[27] - 179.7) < 0.01);
        assert(std::abs(decay.get_result()[28] - 180.24) < 0.01);
        assert(std::abs(decay.get_result()[30] - 183.69) < 0.01);
        assert(std::abs(decay.get_result()[35] - 183.45) < 0.01);
        assert(std::abs(decay.get_result()[1720] - 111.66) < 0.01);
        assert(std::abs(decay.get_result()[1712] - 117.37) < 0.01);
        assert(std::abs(decay.get_result()[1707] - 125.1) < 0.01);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_HodgesTompkinsVolVisitor()  {

    std::cout << "\nTesting HodgesTompkinsVolVisitor{  } ..." << std::endl;

    typedef StdDataFrame64<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        ht_vol_v<double, std::string, 64>   ht;

        df.single_act_visit<double>("IBM_Close", ht);

        assert(ht.get_result().size() == 1721);
        assert(std::isnan(ht.get_result()[0]));
        assert(std::isnan(ht.get_result()[28]));
        assert(std::abs(ht.get_result()[29] - 0.187655) < 0.00001);
        assert(std::abs(ht.get_result()[30] - 0.187132) < 0.00001);
        assert(std::abs(ht.get_result()[31] - 0.186253) < 0.00001);
        assert(std::abs(ht.get_result()[35] - 0.177077) < 0.00001);
        assert(std::abs(ht.get_result()[1720] - 0.365188) < 0.00001);
        assert(std::abs(ht.get_result()[1712] - 0.326883) < 0.00001);
        assert(std::abs(ht.get_result()[1707] - 0.298478) < 0.00001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_ParkinsonVolVisitor()  {

    std::cout << "\nTesting ParkinsonVolVisitor{  } ..." << std::endl;

    typedef StdDataFrame64<std::string> StrDataFrame;

    StrDataFrame    df;

    try  {
        df.read("SHORT_IBM.csv", io_format::csv2);

        p_vol_v<double, std::string, 64>    pv;

        df.single_act_visit<double, double>("IBM_Low", "IBM_High", pv);

        assert(pv.get_result().size() == 1721);
        assert(std::isnan(pv.get_result()[0]));
        assert(std::isnan(pv.get_result()[28]));
        assert(std::abs(pv.get_result()[29] - 0.143397) < 0.00001);
        assert(std::abs(pv.get_result()[30] - 0.145651) < 0.00001);
        assert(std::abs(pv.get_result()[31] - 0.145266) < 0.00001);
        assert(std::abs(pv.get_result()[35] - 0.144596) < 0.00001);
        assert(std::abs(pv.get_result()[1720] - 0.225651) < 0.00001);
        assert(std::abs(pv.get_result()[1712] - 0.208081) < 0.00001);
        assert(std::abs(pv.get_result()[1707] - 0.236226) < 0.00001);
    }
    catch (const DataFrameError &ex)  {
        std::cout << ex.what() << std::endl;
        ::exit(-1);
    }
}

// -----------------------------------------------------------------------------

static void test_get_view_by_loc()  {

    std::cout << "\nTesting get_view_by_loc() ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123450, 123455, 123450, 123449 };
    StlVecType<double>         d1 = { 1, 2, 3, 4, 5, 6, 7 };
    StlVecType<double>         d2 = { 8, 9, 10, 11, 12, 13, 14 };
    StlVecType<double>         d3 = { 15, 16, 17, 18, 19, 20, 21 };
    StlVecType<double>         d4 = { 22, 23, 24, 25 };
    StlVecType<std::string>    s1 =
        { "11", "22", "33", "xx", "yy", "gg", "string" };
    MyDataFrame                 df;

    df.load_data(std::move(idx),
                 std::make_pair("col_1", d1),
                 std::make_pair("col_2", d2),
                 std::make_pair("col_3", d3),
                 std::make_pair("col_4", d4),
                 std::make_pair("col_str", s1));

    auto  memory_use1 = df.get_memory_usage<double>("col_3");

    std::cout << "DataFrame Memory Usage:\n" << memory_use1 << std::endl;

    typedef MyDataFrame::View MyDataFrameView;
    typedef MyDataFrame::ConstView MyDataFrameConstView;

    const MyDataFrame   &const_df = df;
    MyDataFrameView         dfv =
        df.get_view_by_loc<double, std::string>(Index2D<long> { 3, 6 });
    MyDataFrameView         dfv2 =
        df.get_view_by_loc<double, std::string>(Index2D<long> { -5, -1 });
    MyDataFrameConstView    dfcv =
        const_df.get_view_by_loc<double, std::string>(Index2D<long> { 3, 6 });
    MyDataFrameConstView    dfcv2 =
        const_df.get_view_by_loc<double, std::string>(Index2D<long> { -5, -1 });

    dfv.shrink_to_fit<double, std::string>();
    dfv.write<std::ostream, double, std::string>(std::cout);
    dfv2.write<std::ostream, double, std::string>(std::cout);
    dfv.get_column<double>("col_3")[0] = 88.0;
    assert(dfv.get_column<double>("col_3")[0] ==
           df.get_column<double>("col_3")[3]);
    assert(dfv.get_column<double>("col_3")[0] == 88.0);
    assert(dfcv.get_column<double>("col_3")[0] ==
           df.get_column<double>("col_3")[3]);
    assert(dfcv.get_column<double>("col_3")[0] == 88.0);

    auto  memory_use2 = dfv.get_memory_usage<double>("col_3");

    std::cout << "View Memory Usage:\n" << memory_use2 << std::endl;
}

// -----------------------------------------------------------------------------

static void test_get_view_by_idx_slicing()  {

    std::cout << "\nTesting get_view_by_idx()/slicing ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466 };
    StlVecType<double> d1 = { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14 };
    StlVecType<double> d2 = { 8, 9, 10, 11, 12, 13, 14, 20, 22, 23,
                               30, 31, 32, 1.89 };
    StlVecType<double> d3 = { 15, 16, 17, 18, 19, 20, 21,
                               0.34, 1.56, 0.34, 2.3, 0.1, 0.89, 0.45 };
    StlVecType<int>    i1 = { 22, 23, 24, 25, 99, 100, 101, 3, 2 };
    MyDataFrame         df;

    df.load_data(std::move(idx),
                 std::make_pair("col_1", d1),
                 std::make_pair("col_2", d2),
                 std::make_pair("col_3", d3),
                 std::make_pair("col_4", i1));

    typedef MyDataFrame::View MyDataFrameView;
    typedef MyDataFrame::ConstView MyDataFrameConstView;

    const MyDataFrame   &const_df = df;

    MyDataFrame             df2 =
        df.get_data_by_idx<double, int>(
            Index2D<MyDataFrame::IndexType> { 123452, 123460 });
    MyDataFrameView         dfv =
        df.get_view_by_idx<double, int>(
            Index2D<MyDataFrame::IndexType> { 123452, 123466 });
    MyDataFrameConstView    dfcv =
        const_df.get_view_by_idx<double, int>(
            Index2D<MyDataFrame::IndexType> { 123452, 123466 });

    df.write<std::ostream, double, int>(std::cout);
    df2.write<std::ostream, double, int>(std::cout);
    dfv.write<std::ostream, double, int>(std::cout);

    dfv.get_column<double>("col_3")[0] = 88.0;
    assert(dfv.get_column<double>("col_3")[0] ==
           df.get_column<double>("col_3")[2]);
    assert(dfv.get_column<double>("col_3")[0] == 88.0);
    assert(dfv.shape().first == 12);  // added
    assert(dfcv.get_column<double>("col_3")[0] ==
           df.get_column<double>("col_3")[2]);
    assert(dfcv.get_column<double>("col_3")[0] == 88.0);
    assert(dfcv.shape().first == 12);  // added
}

// -----------------------------------------------------------------------------

static void test_get_data()  {

    std::cout << "\nTesting get_[data|view]() ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460, 123461, 123462, 123466 };
    StlVecType<double> d1 = { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14 };
    StlVecType<double> d2 = { 8, 9, 10, 11, 12, 13, 14, 20, 22, 23,
                               30, 31, 32, 1.89 };
    StlVecType<double> d3 = { 15, 16, 17, 18, 19, 20, 21,
                               0.34, 1.56, 0.34, 2.3, 0.1, 0.89, 0.45 };
    StlVecType<int>    i1 = { 22, 23, 24, 25, 99, 100, 101, 3, 2 };
    MyDataFrame         df;

    df.load_data(std::move(idx),
                 std::make_pair("col_1", d1),
                 std::make_pair("col_2", d2),
                 std::make_pair("col_3", d3),
                 std::make_pair("col_4", i1));

    auto    df2 = df.get_data<double, int>({ "col_1", "col_4"});

    assert((! df2.has_column("col_2")));
    assert((! df2.has_column("col_3")));
    assert((df2.get_column<double>("col_1")[11] == 12));
    assert((df2.get_column<int>("col_4")[8] == 2));
    assert((df2.get_index()[3] == 123453));

    typedef MyDataFrame::View MyDataFrameView;
    typedef MyDataFrame::ConstView MyDataFrameConstView;

    const MyDataFrame       &const_df = df;
    MyDataFrameView         df3 =
        df.get_view<double, int>({ "col_1", "col_4"});
    MyDataFrameConstView    const_df3 =
        const_df.get_view<double, int>({ "col_1", "col_4"});

    assert((! df3.has_column("col_2")));
    assert((! df3.has_column("col_3")));
    assert((df3.get_column<double>("col_1")[11] == 12));
    assert((df3.get_column<int>("col_4")[8] == 2));
    assert((df3.get_index()[3] == 123453));

    df3.get_index()[3] = 100;
    df3.get_column<int>("col_4")[8] = 101;
    df3.get_column<double>("col_1")[11] = 102.2;

    assert((df3.get_column<double>("col_1")[11] == 102.2));
    assert((df3.get_column<int>("col_4")[8] == 101));
    assert((df3.get_index()[3] == 100));
    assert((df.get_column<double>("col_1")[11] == 102.2));
    assert((df.get_column<int>("col_4")[8] == 101));
    assert((df.get_index()[3] == 100));

    assert((const_df3.get_column<double>("col_1")[11] == 102.2));
    assert((const_df3.get_column<int>("col_4")[8] == 101));
    assert((const_df3.get_index()[3] == 100));
}

// -----------------------------------------------------------------------------

static void test_get_data_by_sel()  {

    std::cout << "\nTesting get_data_by_sel() ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456 };
    StlVecType<double> d1 = { 1, 2, 3, 4, 5, 6, 7 };
    StlVecType<double> d2 = { 8, 9, 10, 11, 12, 13, 14 };
    StlVecType<double> d3 = { 15, 16, 17, 18, 19, 20, 21 };
    StlVecType<double> d4 = { 22, 23, 24, 25 };
    StlVecType<std::string> s1 = { "11", "22", "33", "ee", "ff", "gg", "ll" };
    MyDataFrame         df;

    df.load_data(std::move(idx),
                 std::make_pair("col_1", d1),
                 std::make_pair("col_2", d2),
                 std::make_pair("col_3", d3),
                 std::make_pair("col_str", s1));
    df.load_column("col_4", std::move(d4), nan_policy::dont_pad_with_nans);

    auto    functor =
        [](const unsigned long &, const double &val)-> bool {
            return (val >= 5);
        };
    auto    result =
        df.get_data_by_sel<double, decltype(functor), double, std::string>
            ("col_1", functor);

    assert(result.get_index().size() == 3);
    assert(result.get_column<double>("col_1").size() == 3);
    assert(result.get_column<std::string>("col_str").size() == 3);
    assert(result.get_column<double>("col_4").size() == 0);
    assert(result.get_index()[0] == 123454);
    assert(result.get_index()[2] == 123456);
    assert(result.get_column<double>("col_2")[1] == 13);
    assert(result.get_column<std::string>("col_str")[1] == "gg");
    assert(result.get_column<std::string>("col_str")[2] == "ll");
    assert(result.get_column<double>("col_1")[1] == 6);
    assert(result.get_column<double>("col_1")[2] == 7);

    auto    functor2 =
        [](const unsigned long &,
           const double &val1,
           const double &val2,
           const std::string &val3)-> bool {
            return (val1 >= 5 || val2 == 15 || val3 == "33");
        };
    auto    result2 =
        df.get_data_by_sel<double,
                           double,
                           std::string,
                           decltype(functor2),
                           double, std::string>
        ("col_1", "col_3", "col_str", functor2);

    assert(result2.get_index().size() == 5);
    assert(result2.get_column<double>("col_1").size() == 5);
    assert(result2.get_column<std::string>("col_str").size() == 5);
    assert(result2.get_column<double>("col_4").size() == 2);
    assert(result2.get_index()[0] == 123450);
    assert(result2.get_index()[2] == 123454);
    assert(result2.get_index()[4] == 123456);
    assert(result2.get_column<double>("col_2")[0] == 8);
    assert(result2.get_column<double>("col_2")[1] == 10);
    assert(result2.get_column<double>("col_2")[3] == 13);
    assert(result2.get_column<double>("col_4")[0] == 22);
    assert(result2.get_column<double>("col_4")[1] == 24);
    assert(result2.get_column<std::string>("col_str")[0] == "11");
    assert(result2.get_column<std::string>("col_str")[1] == "33");
    assert(result2.get_column<std::string>("col_str")[2] == "ff");
    assert(result2.get_column<std::string>("col_str")[4] == "ll");
    assert(result2.get_column<double>("col_1")[0] == 1);
    assert(result2.get_column<double>("col_1")[1] == 3);
    assert(result2.get_column<double>("col_1")[2] == 5);

    StlVecType<std::string> s2 = { "aa", "bb", "cc", "10", "11", "12", "14" };

    df.load_column("col_str2", s2);

    auto    functor3 =
        [](const unsigned long &,
           const double &val1,
           const double &,
           const double &val3,
           const std::string &,
           const std::string &val5)-> bool {
            return (val1 >= 5 || val3 == 15 || val5 == "cc");
        };
    auto    result3 =
        df.get_data_by_sel<double,
                           double,
                           double,
                           std::string,
                           std::string,
                           decltype(functor3),
                           double, std::string>
        ("col_1", "col_2", "col_3", "col_str", "col_str2", functor3);

    const MyDataFrame   &const_df = df;

    auto    result4 =
        df.get_view_by_sel<double,
                           double,
                           double,
                           std::string,
                           std::string,
                           decltype(functor3),
                           double, std::string>
        ("col_1", "col_2", "col_3", "col_str", "col_str2", functor3);
    auto    const_result4 =
        const_df.get_view_by_sel<double,
                                 double,
                                 double,
                                 std::string,
                                 std::string,
                                 decltype(functor3),
                                 double, std::string>
        ("col_1", "col_2", "col_3", "col_str", "col_str2", functor3);

    assert(result3.get_index().size() == 5);
    assert(result4.get_index().size() == 5);
    assert(result3.get_column<double>("col_1").size() == 5);
    assert(result4.get_column<double>("col_1").size() == 5);
    assert(result3.get_column<double>("col_2")[3] == 13);
    assert(result4.get_column<double>("col_2")[3] == 13);
    assert(result3.get_column<std::string>("col_str")[2] == "ff");
    assert(result4.get_column<std::string>("col_str")[2] == "ff");
    assert(result3.get_column<double>("col_1")[2] == 5);
    assert(result4.get_column<double>("col_1")[2] == 5);

    assert(const_result4.get_index().size() == 5);
    assert(const_result4.get_column<double>("col_1").size() == 5);
    assert(const_result4.get_column<double>("col_2")[3] == 13);
    assert(const_result4.get_column<std::string>("col_str")[2] == "ff");
    assert(const_result4.get_column<double>("col_1")[2] == 5);
}

// -----------------------------------------------------------------------------

static void test_get_data_by_sel13()  {

    std::cout << "\nTesting get_data_by_sel13() ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456 };
    StlVecType<double> d1 = { 1, 2, 3, 4, 5, 6, 7 };
    StlVecType<double> d2 = { 8, 9, 10, 11, 12, 13, 14 };
    StlVecType<double> d3 = { 15, 16, 17, 18, 19, 20, 21 };
    StlVecType<double> d4 = { 22, 23, 24, 25 };
    StlVecType<double> d5 = { 15, 16, 17, 18, 19, 20, 21 };
    StlVecType<double> d6 = { 15, 16, 17, 18, 19, 20, 21 };
    StlVecType<double> d7 = { 15, 16, 17, 18, 19, 20, 21 };
    StlVecType<std::string> s1 = { "11", "22", "33", "ee", "ff", "gg", "ll" };
    StlVecType<std::string> s2 = { "11", "22", "33", "ee", "ff", "gg", "ll" };
    StlVecType<std::string> s3 = { "11", "22", "33", "ee", "ff", "gg", "ll" };
    StlVecType<std::string> s4 = { "11", "22", "33", "ee", "ff", "gg", "ll" };
    StlVecType<std::string> s5 = { "11", "22", "33", "ee", "ff", "gg", "ll" };
    StlVecType<int>         i1 = { 15, 16, 17, 18, 19, 20, 21 };
    StlVecType<int>         i2 = { 15, 16, 17, 18, 19, 20, 21 };
    StlVecType<int>         i3 = { 15, 16, 17, 18, 19, 20, 21 };
    StlVecType<int>         i4 = { 15, 16, 17, 18, 19, 20, 21 };
    MyDataFrame             df;

    df.load_data(std::move(idx),
                 std::make_pair("col_1", d1),
                 std::make_pair("col_2", d2),
                 std::make_pair("col_3", d3),
                 std::make_pair("col_4", d4),
                 std::make_pair("col_5", d5),
                 std::make_pair("col_6", d6),
                 std::make_pair("col_7", d7),
                 std::make_pair("col_str1", s1),
                 std::make_pair("col_str2", s2),
                 std::make_pair("col_str3", s3),
                 std::make_pair("col_str4", s4),
                 std::make_pair("col_str5", s5),
                 std::make_pair("col_int1", i1),
                 std::make_pair("col_int2", i2),
                 std::make_pair("col_int3", i3),
                 std::make_pair("col_int4", i4));


    auto    functor =
        [](const unsigned long &,
           const double &val1,
           const double &,
           const double &val3,
           const std::string &,
           const std::string &str_val1,
           const int &,
           const int &,
           const int &,
           const int &,
           const double &,
           const double &,
           const double &,
           const std::string &)-> bool {
            return (val1 >= 5 || val3 == 15 || str_val1 == "cc");
        };
    auto    result =
        df.get_data_by_sel<double,
                           double,
                           double,
                           std::string,
                           std::string,
                           int,
                           int,
                           int,
                           int,
                           double,
                           double,
                           double,
                           std::string,
                           decltype(functor),
                           double, int, std::string>
        ("col_1", "col_2", "col_3", "col_str1", "col_str2",
         "col_int1", "col_int2", "col_int3", "col_int4",
         "col_4", "col_5", "col_6", "col_str5",
         functor);

    result.write<std::ostream, double, int, std::string>(std::cout);
}

// -----------------------------------------------------------------------------

static void test_get_view_by_sel()  {

    std::cout << "\nTesting get_view_by_sel() ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456 };
    StlVecType<double> d1 = { 1, 2, 3, 4, 5, 6, 7 };
    StlVecType<double> d2 = { 8, 9, 10, 11, 12, 13, 14 };
    StlVecType<double> d3 = { 15, 16, 17, 18, 19, 20, 21 };
    StlVecType<double> d4 = { 22, 23, 24, 25 };
    StlVecType<std::string> s1 = { "11", "22", "33", "ee", "ff", "gg", "ll" };
    MyDataFrame         df;

    df.load_data(std::move(idx),
                 std::make_pair("col_1", d1),
                 std::make_pair("col_2", d2),
                 std::make_pair("col_3", d3),
                 std::make_pair("col_str", s1));
    df.load_column("col_4", std::move(d4), nan_policy::dont_pad_with_nans);

    const MyDataFrame   &const_df = df;
    auto    functor =
        [](const unsigned long &, const double &val)-> bool {
            return (val >= 5);
        };
    auto    result =
        df.get_view_by_sel<double, decltype(functor), double, std::string>
            ("col_1", functor);
    auto    const_result =
        const_df.get_view_by_sel<double, decltype(functor), double, std::string>
            ("col_1", functor);

    result.shrink_to_fit<double, std::string>();
    assert(result.get_index().size() == 3);
    assert(result.get_column<double>("col_1").size() == 3);
    assert(result.get_column<std::string>("col_str").size() == 3);
    assert(result.get_column<double>("col_4").size() == 0);
    assert(result.get_index()[0] == 123454);
    assert(result.get_index()[2] == 123456);
    assert(result.get_column<double>("col_2")[1] == 13);
    assert(result.get_column<std::string>("col_str")[1] == "gg");
    assert(result.get_column<std::string>("col_str")[2] == "ll");
    assert(result.get_column<double>("col_1")[1] == 6);
    assert(result.get_column<double>("col_1")[2] == 7);

    assert(const_result.get_index().size() == 3);
    assert(const_result.get_column<double>("col_1").size() == 3);
    assert(const_result.get_column<std::string>("col_str").size() == 3);
    assert(const_result.get_column<double>("col_4").size() == 0);
    assert(const_result.get_index()[0] == 123454);
    assert(const_result.get_index()[2] == 123456);
    assert(const_result.get_column<double>("col_2")[1] == 13);
    assert(const_result.get_column<std::string>("col_str")[1] == "gg");
    assert(const_result.get_column<std::string>("col_str")[2] == "ll");
    assert(const_result.get_column<double>("col_1")[1] == 6);
    assert(const_result.get_column<double>("col_1")[2] == 7);

    result.get_column<double>("col_1")[1] = 600;
    assert(result.get_column<double>("col_1")[1] == 600);
    assert(const_result.get_column<double>("col_1")[1] == 600);
    assert(df.get_column<double>("col_1")[5] == 600);

    auto    functor2 =
        [](const unsigned long &,
           const double &val1,
           const double &val2)-> bool {
            return (val1 >= 5 || val2 == 15);
        };
    auto    result2 =
        df.get_view_by_sel<double,
                           double,
                           decltype(functor2),
                           double, std::string>
        ("col_1", "col_3", functor2);
    auto    const_result2 =
        const_df.get_view_by_sel<double,
                                 double,
                                 decltype(functor2),
                                 double, std::string>
        ("col_1", "col_3", functor2);

    auto    functor3 =
        [](const unsigned long &,
           const double &val1,
           const double &val2,
           const std::string val3)-> bool {
            return (val1 >= 5 || val2 == 15 || val3 == "33");
        };
    auto    result3 =
        df.get_view_by_sel<double,
                           double,
                           std::string,
                           decltype(functor3),
                           double, std::string>
        ("col_1", "col_3", "col_str", functor3);
    auto    const_result3 =
        const_df.get_view_by_sel<double,
                                 double,
                                 std::string,
                                 decltype(functor3),
                                 double, std::string>
        ("col_1", "col_3", "col_str", functor3);

    assert(result3.get_index().size() == 5);
    assert(result3.get_column<double>("col_1").size() == 5);
    assert(result3.get_column<std::string>("col_str").size() == 5);
    assert(result3.get_column<double>("col_4").size() == 2);
    assert(result3.get_index()[0] == 123450);
    assert(result3.get_index()[2] == 123454);
    assert(result3.get_index()[4] == 123456);
    assert(result3.get_column<double>("col_2")[0] == 8);
    assert(result3.get_column<double>("col_2")[1] == 10);
    assert(result3.get_column<double>("col_2")[3] == 13);
    assert(result3.get_column<double>("col_4")[0] == 22);
    assert(result3.get_column<double>("col_4")[1] == 24);
    assert(result3.get_column<std::string>("col_str")[0] == "11");
    assert(result3.get_column<std::string>("col_str")[1] == "33");
    assert(result3.get_column<std::string>("col_str")[2] == "ff");
    assert(result3.get_column<std::string>("col_str")[4] == "ll");
    assert(result3.get_column<double>("col_1")[0] == 1);
    assert(result3.get_column<double>("col_1")[1] == 3);
    assert(result3.get_column<double>("col_1")[2] == 5);

    assert(const_result3.get_index().size() == 5);
    assert(const_result3.get_column<double>("col_1").size() == 5);
    assert(const_result3.get_column<std::string>("col_str").size() == 5);
    assert(const_result3.get_column<double>("col_4").size() == 2);
    assert(const_result3.get_index()[0] == 123450);
    assert(const_result3.get_index()[2] == 123454);
    assert(const_result3.get_index()[4] == 123456);
    assert(const_result3.get_column<double>("col_2")[0] == 8);
    assert(const_result3.get_column<double>("col_2")[1] == 10);
    assert(const_result3.get_column<double>("col_2")[3] == 13);
    assert(const_result3.get_column<double>("col_4")[0] == 22);
    assert(const_result3.get_column<double>("col_4")[1] == 24);
    assert(const_result3.get_column<std::string>("col_str")[0] == "11");
    assert(const_result3.get_column<std::string>("col_str")[1] == "33");
    assert(const_result3.get_column<std::string>("col_str")[2] == "ff");
    assert(const_result3.get_column<std::string>("col_str")[4] == "ll");
    assert(const_result3.get_column<double>("col_1")[0] == 1);
    assert(const_result3.get_column<double>("col_1")[1] == 3);
    assert(const_result3.get_column<double>("col_1")[2] == 5);
}

// -----------------------------------------------------------------------------

static void test_get_view_by_rand()  {

    std::cout << "\nTesting get_view_by_rand() ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123453, 123454, 123455, 123456,
          123457, 123458, 123459, 123460 };
    StlVecType<double> d1 = { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11 };
    StlVecType<double> d2 = { 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18 };
    StlVecType<double> d3 = { 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25 };
    StlVecType<double> d4 = { 22, 23, 24, 25, 26, 27 };
    StlVecType<std::string> s1 =
        { "11", "22", "33", "aa", "bb", "cc", "dd", "tt", "uu", "ii", "88" };
    MyDataFrame         df;

    df.load_data(std::move(idx),
                 std::make_pair("col_1", d1),
                 std::make_pair("col_2", d2),
                 std::make_pair("col_3", d3),
                 std::make_pair("col_str", s1));
    df.load_column("col_4", std::move(d4), nan_policy::dont_pad_with_nans);

    const MyDataFrame   &const_df = df;
    auto    result =
        df.get_view_by_rand<double, std::string>
            (random_policy::num_rows_no_seed, 5);
    auto    result2 =
        df.get_view_by_rand<double, std::string>
            (random_policy::frac_rows_with_seed, 0.8, 23);
    auto    const_result =
        const_df.get_view_by_rand<double, std::string>
            (random_policy::num_rows_no_seed, 5);
    auto    const_result2 =
        const_df.get_view_by_rand<double, std::string>
            (random_policy::frac_rows_with_seed, 0.8, 23);

    result2.write<std::ostream, double, std::string>(std::cout);

    // assert(result2.get_index().size() == 6);
    // assert(result2.get_column<double>("col_1").size() == 6);
    // assert(result2.get_column<double>("col_4").size() == 1);
    // assert(result2.get_column<std::string>("col_str").size() == 6);
    // assert(result2.get_column<double>("col_4")[0] == 25.0);
    // assert(result2.get_column<double>("col_3")[4] == 24.0);
    // assert(result2.get_column<double>("col_1")[5] == 11.0);
    // assert(result2.get_column<std::string>("col_str")[4] == "ii");

    // result2.get_column<std::string>("col_str")[4] = "TEST";
    // assert(result2.get_column<std::string>("col_str")[4] == "TEST");
    // assert(result2.get_column<std::string>("col_str")[4] ==
    //        df.get_column<std::string>("col_str")[9]);
}

// -----------------------------------------------------------------------------

static void test_get_view_by_loc_location()  {

    std::cout << "\nTesting get_view_by_loc(locations) ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123450, 123455, 123450, 123449 };
    StlVecType<double> d1 = { 1, 2, 3, 4, 5, 6, 7 };
    StlVecType<double> d2 = { 8, 9, 10, 11, 12, 13, 14 };
    StlVecType<double> d3 = { 15, 16, 17, 18, 19, 20, 21 };
    StlVecType<double> d4 = { 22, 23, 24, 25 };
    MyDataFrame         df;

    df.load_data(std::move(idx),
                 std::make_pair("col_1", d1),
                 std::make_pair("col_2", d2),
                 std::make_pair("col_3", d3),
                 std::make_pair("col_4", d4));

    const MyDataFrame   &const_df = df;

    auto    dfv1 = df.get_view_by_loc<double>(StlVecType<long> { 3, 6 });
    auto    dfv2 = df.get_view_by_loc<double>(StlVecType<long> { -4, -1 , 5 });
    auto    const_dfv1 =
        const_df.get_view_by_loc<double>(StlVecType<long> { 3, 6 });
    auto    const_dfv2 =
        const_df.get_view_by_loc<double>(StlVecType<long> { -4, -1 , 5 });

    assert(dfv1.get_index().size() == 2);
    assert(dfv1.get_column<double>("col_3").size() == 2);
    assert(dfv1.get_column<double>("col_2").size() == 2);
    assert(dfv1.get_index()[0] == 123450);
    assert(dfv1.get_index()[1] == 123449);
    assert(dfv1.get_column<double>("col_3")[0] == 18.0);
    assert(dfv1.get_column<double>("col_2")[1] == 14.0);
    assert(std::isnan(dfv1.get_column<double>("col_4")[1]));

    assert(const_dfv1.get_index().size() == 2);
    assert(const_dfv1.get_column<double>("col_3").size() == 2);
    assert(const_dfv1.get_column<double>("col_2").size() == 2);
    assert(const_dfv1.get_index()[0] == 123450);
    assert(const_dfv1.get_index()[1] == 123449);
    assert(const_dfv1.get_column<double>("col_3")[0] == 18.0);
    assert(const_dfv1.get_column<double>("col_2")[1] == 14.0);
    assert(std::isnan(const_dfv1.get_column<double>("col_4")[1]));

    assert(dfv2.get_index().size() == 3);
    assert(dfv2.get_column<double>("col_3").size() == 3);
    assert(dfv2.get_column<double>("col_2").size() == 3);
    assert(dfv2.get_column<double>("col_1").size() == 3);
    assert(dfv2.get_index()[0] == 123450);
    assert(dfv2.get_index()[1] == 123449);
    assert(dfv2.get_index()[2] == 123450);
    assert(dfv2.get_column<double>("col_1")[0] == 4.0);
    assert(dfv2.get_column<double>("col_2")[2] == 13.0);
    assert(dfv2.get_column<double>("col_4")[0] == 25.0);
    assert(std::isnan(dfv2.get_column<double>("col_4")[1]));
    assert(std::isnan(dfv2.get_column<double>("col_4")[2]));

    assert(const_dfv2.get_index().size() == 3);
    assert(const_dfv2.get_column<double>("col_3").size() == 3);
    assert(const_dfv2.get_column<double>("col_2").size() == 3);
    assert(const_dfv2.get_column<double>("col_1").size() == 3);
    assert(const_dfv2.get_index()[0] == 123450);
    assert(const_dfv2.get_index()[1] == 123449);
    assert(const_dfv2.get_index()[2] == 123450);
    assert(const_dfv2.get_column<double>("col_1")[0] == 4.0);
    assert(const_dfv2.get_column<double>("col_2")[2] == 13.0);
    assert(const_dfv2.get_column<double>("col_4")[0] == 25.0);
    assert(std::isnan(const_dfv2.get_column<double>("col_4")[1]));
    assert(std::isnan(const_dfv2.get_column<double>("col_4")[2]));

    dfv2.get_column<double>("col_1")[0] = 101.0;
    assert(dfv2.get_column<double>("col_1")[0] == 101.0);
    assert(const_dfv2.get_column<double>("col_1")[0] == 101.0);
    assert(df.get_column<double>("col_1")[3] == 101.0);

    auto  memory_use = dfv2.get_memory_usage<double>("col_3");

    std::cout << "View Memory Usage:\n" << memory_use << std::endl;
}

// -----------------------------------------------------------------------------

static void test_get_view_by_idx_values()  {

    std::cout << "\nTesting get_view_by_idx(values) ..." << std::endl;

    StlVecType<unsigned long>  idx =
        { 123450, 123451, 123452, 123450, 123455, 123450, 123449 };
    StlVecType<double> d1 = { 1, 2, 3, 4, 5, 6, 7 };
    StlVecType<double> d2 = { 8, 9, 10, 11, 12, 13, 14 };
    StlVecType<double> d3 = { 15, 16, 17, 18, 19, 20, 21 };
    StlVecType<double> d4 = { 22, 23, 24, 25 };
    MyDataFrame         df;

    df.load_data(std::move(idx),
                 std::make_pair("col_1", d1),
                 std::make_pair("col_2", d2),
                 std::make_pair("col_3", d3),
                 std::make_pair("col_4", d4));

    const MyDataFrame   &const_df = df;

    auto    dfv1 =
        df.get_view_by_idx<double>(
            StlVecType<MyDataFrame::IndexType> { 123452, 123455 });
    auto    const_dfv1 =
        const_df.get_view_by_idx<double>(
            StlVecType<MyDataFrame::IndexType> { 123452, 123455 });
    auto    dfv2 =
        df.get_view_by_idx<double>(
            StlVecType<MyDataFrame::IndexType> { 123449, 123450 });
    auto    const_dfv2 =
        const_df.get_view_by_idx<double>(
            StlVecType<MyDataFrame::IndexType> { 123449, 123450 });

    assert(dfv1.get_index().size() == 2);
    assert(dfv1.get_column<double>("col_3").size() == 2);
    assert(dfv1.get_column<double>("col_2").size() == 2);
    assert(dfv1.get_index()[0] == 123452);
    assert(dfv1.get_index()[1] == 123455);
    assert(dfv1.get_column<double>("col_3")[0] == 17.0);
    assert(dfv1.get_column<double>("col_2")[1] == 12.0);
    assert(std::isnan(dfv1.get_column<double>("col_4")[1]));

    assert(const_dfv1.get_index().size() == 2);
    assert(const_dfv1.get_column<double>("col_3").size() == 2);
    assert(const_dfv1.get_column<double>("col_2").size() == 2);
    assert(const_dfv1.get_index()[0] == 123452);
    assert(const_dfv1.get_index()[1] == 123455);
    assert(const_dfv1.get_column<double>("col_3")[0] == 17.0);
    assert(const_dfv1.get_column<double>("col_2")[1] == 12.0);
    assert(std::isnan(const_dfv1.get_column<double>("col_4")[1]));

    assert(dfv2.get_index().size() == 4);
    assert(dfv2.get_column<double>("col_3").size() == 4);
    assert(dfv2.get_column<double>("col_2").size() == 4);
    assert(dfv2.get_column<double>("col_1").size() == 4);
    assert(dfv2.get_index()[0] == 123450);
    assert(dfv2.get_index()[1] == 123450);
    assert(dfv2.get_index()[2] == 123450);
    assert(dfv2.get_index()[3] == 123449);
    assert(dfv2.get_column<double>("col_1")[0] == 1.0);
    assert(dfv2.get_column<double>("col_2")[2] == 13.0);
    assert(dfv2.get_column<double>("col_4")[0] == 22.0);
    assert(dfv2.get_column<double>("col_4")[1] == 25.0);
    assert(std::isnan(dfv2.get_column<double>("col_4")[2]));
    assert(std::isnan(dfv2.get_column<double>("col_4")[3]));

    assert(const_dfv2.get_index().size() == 4);
    assert(const_dfv2.get_column<double>("col_3").size() == 4);
    assert(const_dfv2.get_column<double>("col_2").size() == 4);
    assert(const_dfv2.get_column<double>("col_1").size() == 4);
    assert(const_dfv2.get_index()[0] == 123450);
    assert(const_dfv2.get_index()[1] == 123450);
    assert(const_dfv2.get_index()[2] == 123450);
    assert(const_dfv2.get_index()[3] == 123449);
    assert(const_dfv2.get_column<double>("col_1")[0] == 1.0);
    assert(const_dfv2.get_column<double>("col_2")[2] == 13.0);
    assert(const_dfv2.get_column<double>("col_4")[0] == 22.0);
    assert(const_dfv2.get_column<double>("col_4")[1] == 25.0);
    assert(std::isnan(const_dfv2.get_column<double>("col_4")[2]));
    assert(std::isnan(const_dfv2.get_column<double>("col_4")[3]));

    dfv2.get_column<double>("col_1")[0] = 101.0;
    assert(dfv2.get_column<double>("col_1")[0] == 101.0);
    assert(df.get_column<double>("col_1")[0] == 101.0);
}

// -----------------------------------------------------------------------------

static void test_groupby_stress()  {

    std::cout << "\nTesting groupby( ) stress ..." << std::endl;

    using IdxType = MyDataFrame::IndexType;

    struct  Data  {
        StlVecType<IdxType>     idx;
        StlVecType<int>         k1;
        StlVecType<double>      k2;
        StlVecType<std::string> k3;
        StlVecType<double>      v;
        StlVecType<int>         w;  // Row number, exposes the order of rows
    };

    std::mt19937_64 gen(42);

    // Duplicate keys everywhere. The index is either sorted or random with
    // duplicates.
    //
    const auto  gen_data =
        [&gen](std::size_t n, int dist, bool sorted_idx) -> Data  {
            Data    d;

            for (std::size_t i = 0; i < n; ++i)  {
                d.idx.push_back(sorted_idx ? IdxType(i)
                                           : IdxType(gen() % (n / 2 + 1)));
                d.k1.push_back(int(gen() % dist));
                d.k2.push_back(double(gen() % dist));
                d.k3.push_back("s" + std::to_string(gen() % dist));
                d.v.push_back(double(int(gen() % 1000)));
                d.w.push_back(int(i));
            }
            return (d);
        };
    const auto  make_df =
        [](const Data &d) -> MyDataFrame  {
            MyDataFrame df;

            df.load_data(StlVecType<IdxType>(d.idx),
                         std::make_pair("k1", d.k1),
                         std::make_pair("k2", d.k2),
                         std::make_pair("k3", d.k3),
                         std::make_pair("v", d.v),
                         std::make_pair("w", d.w));
            return (df);
        };

    // Brute force reference. key_func(row) returns the group-by values of that
    // row in the same order as the group-by columns of the call. Groups come
    // out sorted by key, and the rows of each group are in their original
    // order.
    //
    const auto  verify =
        [](const Data &d, MyDataFrame &result, auto key_func) -> void  {
            std::map<decltype(key_func(0)), StlVecType<std::size_t>>  groups;

            for (std::size_t i = 0; i < d.idx.size(); ++i)
                groups[key_func(i)].push_back(i);

            assert(result.get_index().size() == groups.size());

            const auto  &res_idx = result.get_index();
            const auto  &sum_v = result.get_column<double>("sum_v");
            const auto  &first_w = result.get_column<int>("first_w");
            const auto  &last_w = result.get_column<int>("last_w");
            const auto  &cnt = result.get_column<std::size_t>("cnt");
            std::size_t g = 0;

            for (const auto &[key, rows] : groups)  {
                double  sum = 0;

                for (auto r : rows)  sum += d.v[r];
                assert(sum_v[g] == sum);
                assert(cnt[g] == rows.size());
                // These depend on the order of rows within a group
                //
                assert(first_w[g] == d.w[rows.front()]);
                assert(last_w[g] == d.w[rows.back()]);
                assert(res_idx[g] == d.idx[rows.back()]);
                ++g;
            }
        };

#define GB_VISITORS \
    std::make_tuple("v", "sum_v", SumVisitor<double, IdxType>()), \
    std::make_tuple("w", "first_w", FirstVisitor<int, IdxType>()), \
    std::make_tuple("w", "last_w", LastVisitor<int, IdxType>()), \
    std::make_tuple("w", "cnt", CountVisitor<int, IdxType>())

    for (std::size_t n : { 1, 2, 3, 10, 1000, 20000 })
        for (int dist : { 1, 2, 7, 50 })
            for (bool sorted_idx : { false, true })  {
                const Data  d = gen_data(n, dist, sorted_idx);
                MyDataFrame df = make_df(d);

                auto    res1 =
                    df.groupby1<int>(
                        "k1", LastVisitor<IdxType, IdxType>(), GB_VISITORS);

                verify(d, res1,
                       [&d](std::size_t i) {
                           return (std::make_tuple(d.k1[i]));
                       });

                auto    res2 =
                    df.groupby2<int, double>(
                        "k1", "k2", LastVisitor<IdxType, IdxType>(),
                        GB_VISITORS);

                verify(d, res2,
                       [&d](std::size_t i) {
                           return (std::make_tuple(d.k1[i], d.k2[i]));
                       });

                auto    res3 =
                    df.groupby3<int, double, std::string>(
                        "k1", "k2", "k3", LastVisitor<IdxType, IdxType>(),
                        GB_VISITORS);

                verify(d, res3,
                       [&d](std::size_t i) {
                           return (std::make_tuple(d.k1[i],
                                                   d.k2[i],
                                                   d.k3[i]));
                       });

                // The index as one of the group-by columns
                //
                auto    res4 =
                    df.groupby2<IdxType, int>(
                        DF_INDEX_COL_NAME, "k1",
                        LastVisitor<IdxType, IdxType>(), GB_VISITORS);

                verify(d, res4,
                       [&d](std::size_t i) {
                           return (std::make_tuple(d.idx[i], d.k1[i]));
                       });

                auto    res5 =
                    df.groupby3<int, std::string, IdxType>(
                        "k1", "k3", DF_INDEX_COL_NAME,
                        LastVisitor<IdxType, IdxType>(), GB_VISITORS);

                verify(d, res5,
                       [&d](std::size_t i) {
                           return (std::make_tuple(d.k1[i],
                                                   d.k3[i],
                                                   d.idx[i]));
                       });
            }

#undef GB_VISITORS

    // Only the index
    //
    {
        const Data  d = gen_data(20000, 5, false);
        MyDataFrame df = make_df(d);
        auto        res =
            df.groupby1<IdxType>(
                DF_INDEX_COL_NAME,
                LastVisitor<IdxType, IdxType>(),
                std::make_tuple("w", "first_w", FirstVisitor<int, IdxType>()),
                std::make_tuple("w", "cnt", CountVisitor<int, IdxType>()));
        std::map<IdxType, StlVecType<std::size_t>>  groups;

        for (std::size_t i = 0; i < d.idx.size(); ++i)
            groups[d.idx[i]].push_back(i);
        assert(res.get_index().size() == groups.size());

        std::size_t g = 0;

        for (const auto &[key, rows] : groups)  {
            assert(res.get_index()[g] == key);
            assert(res.get_column<int>("first_w")[g] == d.w[rows.front()]);
            assert(res.get_column<std::size_t>("cnt")[g] == rows.size());
            ++g;
        }
    }

    // Empty DataFrame
    //
    {
        MyDataFrame df;

        df.load_data(StlVecType<IdxType>(),
                     std::make_pair("k1", StlVecType<int>()),
                     std::make_pair("v", StlVecType<double>()));

        auto    res =
            df.groupby1<int>("k1",
                             LastVisitor<IdxType, IdxType>(),
                             std::make_tuple("v",
                                             "sum_v",
                                             SumVisitor<double, IdxType>()));

        assert(res.get_index().empty());
    }

    // A column that is shorter than the group-by column. Rows without a
    // value in that column don't contribute to the visitor.
    //
    {
        MyDataFrame df;

        df.load_data(StlVecType<IdxType> { 1, 2, 3, 4, 5, 6 },
                     std::make_pair("k1",
                                    StlVecType<int> { 3, 1, 2, 1, 3, 2 }));
        df.load_column("v",
                       StlVecType<double> { 10, 20, 30 },
                       nan_policy::dont_pad_with_nans);

        auto    res =
            df.groupby1<int>("k1",
                             LastVisitor<IdxType, IdxType>(),
                             std::make_tuple("v",
                                             "sum_v",
                                             SumVisitor<double, IdxType>()));

        assert(res.get_index().size() == 3);
        assert(res.get_column<double>("sum_v")[0] == 20);  // k1 == 1
        assert(res.get_column<double>("sum_v")[1] == 30);  // k1 == 2
        assert(res.get_column<double>("sum_v")[2] == 10);  // k1 == 3
    }
}

// -----------------------------------------------------------------------------

int main(int, char *[]) {

    MyDataFrame::set_optimum_thread_level();

    test_get_reindexed();
    test_get_reindexed_view();
    test_retype_column();
    test_load_align_column();
    test_get_columns_info();
    test_CategoryVisitor();
    test_FactorizeVisitor();
    test_pattern_match();
    test_ClipVisitor();
    test_SharpeRatioVisitor();
    test_RankVisitor();
    test_SigmoidVisitor();
    test_combine();
    test_RSIVisitor();
    test_remove_duplicates();
    test_groupby();
    test_groupby_2();
    test_groupby_3();
    test_io_format_csv2();
    test_BoxCoxVisitor();
    test_NormalizeVisitor();
    test_HampelFilterVisitor();
    test_PolyFitVisitor();
    test_HurstExponentVisitor();
    test_LogFitVisitor();
    test_ExponentialFitVisitor();
    test_PowerFitVisitor();
    test_QuadraticFitVisitor();
    test_LinearFitVisitor();
    test_CubicSplineFitVisitor();
    test_ExpoSmootherVisitor();
    test_HWExpoSmootherVisitor();
    test_consolidate();
    test_ExtremumSubArrayVisitor();
    test_NExtremumSubArrayVisitor();
    test_LowessVisitor();
    test_StepRollAdopter();
    test_DecomposeVisitor();
    test_DT_IBM_data();
    test_TTestVisitor();
    test_MassIndexVisitor();
    test_HullRollingMeanVisitor();
    test_RollingMidValueVisitor();
    test_DrawdownVisitor();
    test_WilliamPrcRVisitor();
    test_PSLVisitor();
    test_CCIVisitor();
    test_EntropyVisitor();
    test_GarmanKlassVolVisitor();
    test_YangZhangVolVisitor();
    test_no_index_writes();
    test_no_index_reads();
    test_KamaVisitor();
    test_FisherTransVisitor();
    test_PercentPriceOSCIVisitor();
    test_SlopeVisitor();
    test_UltimateOSCIVisitor();
    test_shifting_column();
    test_UlcerIndexVisitor();
    test_bucketize();
    test_RSXVisitor();
    test_TTMTrendVisitor();
    test_ParabolicSARVisitor();
    test_EBSineWaveVisitor();
    test_EhlerSuperSmootherVisitor();
    test_VarIdxDynAvgVisitor();
    test_AbsVisitor();
    test_PivotPointSRVisitor();
    test_AvgDirMovIdxVisitor();
    test_HoltWinterChannelVisitor();
    test_HeikinAshiCndlVisitor();
    test_FastFourierTransVisitor();
    test_CenterOfGravityVisitor();
    test_ArnaudLegouxMAVisitor();
    test_RateOfChangeVisitor();
    test_AccumDistVisitor();
    test_ChaikinMoneyFlowVisitor();
    test_VertHorizFilterVisitor();
    test_OnBalanceVolumeVisitor();
    test_TrueRangeVisitor();
    test_DecayVisitor();
    test_HodgesTompkinsVolVisitor();
    test_ParkinsonVolVisitor();
    test_get_view_by_loc();
    test_get_view_by_idx_slicing();
    test_get_data();
    test_get_data_by_sel();
    test_get_data_by_sel13();
    test_get_view_by_sel();
    test_get_view_by_rand();
    test_get_view_by_loc_location();
    test_get_view_by_idx_values();
    test_groupby_stress();

    return (0);
}

// -----------------------------------------------------------------------------

// Local Variables:
// mode:C++
// tab-width:4
// c-basic-offset:4
// End:
