// Hossein Moein
// September 12, 2017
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
#include <DataFrame/DataFrameStatsVisitors.h>
#include <DataFrame/Utils/Utils.h>

#include<ranges>

// ----------------------------------------------------------------------------

namespace hmdf
{

template<typename I, typename H>
std::pair<typename DataFrame<I, H>::size_type,
          typename DataFrame<I, H>::size_type>
DataFrame<I, H>::shape() const  {

    return (std::make_pair(indices_.size(), column_list_.size()));
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
MemUsage DataFrame<I, H>::get_memory_usage(const char *col_name) const  {

    MemUsage    result;

    [[assume(col_name != nullptr)]];
    result.index_type_size = sizeof(IndexType);
    result.column_type_size = sizeof(T);
    get_mem_numbers_(get_index(),
                     result.index_used_memory, result.index_capacity_memory);
    get_mem_numbers_(get_column<T>(col_name),
                     result.column_used_memory,
                     result.column_capacity_memory);
    return (result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
typename DataFrame<I, H>::size_type
DataFrame<I, H>::col_name_to_idx (const char *col_name) const  {

    for (const auto &[name, idx] : column_list_) [[likely]]
        if (name == col_name)
            return (idx);

    char buffer [512];

    snprintf(buffer, sizeof(buffer) - 1,
             "DataFrame::col_name_to_idx(): ERROR: Cannot find column '%s'",
             col_name);
    throw ColNotFound(buffer);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
const char *
DataFrame<I, H>::col_idx_to_name (size_type col_idx) const  {

    for (const auto &[name, idx] : column_list_) [[likely]]
        if (idx == col_idx)
            return (name.c_str());

    char buffer [512];

    snprintf(buffer, sizeof(buffer) - 1,
             "DataFrame::col_idx_to_name(): ERROR: "
#ifdef _MSC_VER
             "Cannot find column index %zu",
#else
             "Cannot find column index %lu",
#endif // _MSC_VER
              col_idx);
    throw ColNotFound (buffer);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
typename DataFrame<I, H>::template ColumnVecType<T> &
DataFrame<I, H>::get_column (const char *name, bool do_lock)  {

    const SpinGuard guard { do_lock ? lock_ : nullptr };
    const auto      iter { column_tb_.find (name) };

    if (iter != column_tb_.end()) [[likely]]  {
        DataVec &hv { data_[iter->second] };

        return (hv.template get_vector<T>());
    }

    char buffer [512];

    snprintf (buffer, sizeof(buffer) - 1,
              "DataFrame::get_column(): ERROR: Cannot find column '%s'",
              name);
    throw ColNotFound (buffer);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
typename DataFrame<I, H>::template ColumnVecType<typename T::type> &
DataFrame<I, H>::get_column ()  {

    return (get_column<typename T::type>(T::name));
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
typename DataFrame<I, H>::template ColumnVecType<T> &
DataFrame<I, H>::get_column(size_type index, bool do_lock)  {

    return (get_column<T>(column_list_[index].first.c_str(), do_lock));
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
bool DataFrame<I, H>::has_column (const char *name) const  {

    return (column_tb_.contains(name));
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
bool DataFrame<I, H>::
has_column(size_type index) const { return (index < column_list_.size()); }

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
const typename DataFrame<I, H>::template ColumnVecType<T> &
DataFrame<I, H>::get_column (const char *name, bool do_lock) const  {

    return (const_cast<DataFrame *>(this)->get_column<T>(name, do_lock));
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
const typename DataFrame<I, H>::template ColumnVecType<typename T::type> &
DataFrame<I, H>::get_column() const  {

    return (
        const_cast<DataFrame *>(this)->get_column<typename T::type>(T::name));
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
const typename DataFrame<I, H>::template ColumnVecType<T> &
DataFrame<I, H>::get_column(size_type index, bool do_lock) const  {

    return (get_column<T>(column_list_[index].first.c_str(), do_lock));
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
const typename DataFrame<I, H>::IndexVecType &
DataFrame<I, H>::get_index() const  { return (indices_); }

// ----------------------------------------------------------------------------

template<typename I, typename H>
typename DataFrame<I, H>::IndexVecType &
DataFrame<I, H>::get_index()  { return (indices_); }

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename ... Ts>
HeteroVector<std::size_t(H::align_value)> DataFrame<I, H>::
get_row(size_type row_num, const StlVecType<const char *> &col_names) const {

    if (row_num < indices_.size()) [[likely]]  {
        HeteroVector<align_value>   ret_vec;

        ret_vec.template reserve<IndexType>(1);
        ret_vec.push_back(indices_[row_num]);

        get_row_functor_<Ts ...>    functor { ret_vec, row_num };
        const SpinGuard             guard { lock_ };

        for (const auto &name_citer : col_names) [[likely]]  {
            const auto  &citer { column_tb_.find (name_citer) };

            if (citer == column_tb_.end()) [[unlikely]]  {
                char buffer [512];

                snprintf(buffer, sizeof(buffer) - 1,
                        "DataFrame::get_row(): ERROR: Cannot find column '%s'",
                         name_citer);
                throw ColNotFound(buffer);
            }

            data_[citer->second].change(functor);
        }

        return (ret_vec);
    }

    char buffer [512];

#ifdef _MSC_VER
    snprintf(buffer, sizeof(buffer) - 1,
             "DataFrame::get_row(): ERROR: There aren't %zu rows",
#else
    snprintf(buffer, sizeof(buffer) - 1,
             "DataFrame::get_row(): ERROR: There aren't %lu rows",
#endif // _MSC_VER
             row_num);
    throw BadRange(buffer);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename ... Ts>
HeteroVector<std::size_t(H::align_value)> DataFrame<I, H>::
get_row(size_type row_num) const {

    if (row_num < indices_.size()) [[likely]]  {
        HeteroVector<align_value>   ret_vec;

        ret_vec.template reserve<IndexType>(1);
        ret_vec.push_back(indices_[row_num]);

        get_row_functor_<Ts ...>    functor(ret_vec, row_num);
        const SpinGuard             guard(lock_);

        for (const auto &citer : column_list_) [[likely]]
            data_[citer.second].change(functor);

        return (ret_vec);
    }

    char buffer [512];

#ifdef _MSC_VER
    snprintf(buffer, sizeof(buffer) - 1,
             "DataFrame::get_row(): ERROR: There aren't %zu rows",
#else
    snprintf(buffer, sizeof(buffer) - 1,
             "DataFrame::get_row(): ERROR: There aren't %lu rows",
#endif // _MSC_VER
             row_num);
    throw BadRange(buffer);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
Matrix<T, matrix_orient::column_major> DataFrame<I, H>::
get_matrix() const {

    using ret_t = Matrix<T, matrix_orient::column_major>;

    gather_vecs_functor_<T> functor { };

    functor.vecs.reserve(column_list_.size());
    {
        const SpinGuard guard(lock_);

        for (const auto &citer : column_list_) [[likely]]
            data_[citer.second].change(functor);
    }

    ret_t   result {
        long(functor.max_rows), long(functor.vecs.size()), get_nan<T>() };

    for (size_type col { 0 }; col < functor.vecs.size(); ++col)
        for (size_type row { 0 }; row < functor.vecs[col]->size(); ++row)
            result[row, col] = (*(functor.vecs[col]))[row];

    return (result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
Matrix<T, matrix_orient::column_major> DataFrame<I, H>::
get_matrix(std::vector<const char *> &&col_names) const {

    using ret_t = Matrix<T, matrix_orient::column_major>;

    std::vector<const ColumnVecType<T> *>   vecs { };
    size_type                               max_rows { 0 };
    gather_vecs_functor_<T>                 functor { };

    vecs.reserve(col_names.size());
    {
        const SpinGuard guard(lock_);

        for (const auto &col_name : col_names) [[likely]]  {
            const auto  &col = get_column<T>(col_name, false);

            if (max_rows < col.size())  max_rows = col.size();
            vecs.push_back(&col);
        }
    }

    ret_t   result { long(max_rows), long(vecs.size()), get_nan<T>() };

    for (size_type col { 0 }; col < vecs.size(); ++col)
        for (size_type row { 0 }; row < vecs[col]->size(); ++row)
            result[row, col] = (*(vecs[col]))[row];

    return (result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<hashable_equal T>
typename DataFrame<I, H>::template StlVecType<T> DataFrame<I, H>::
get_col_unique_values(const char *name) const  {

    const ColumnVecType<T>  &vec = get_column<T>(name);
    auto                    hash_func =
        [](std::reference_wrapper<const T> v) -> std::size_t  {
            return(std::hash<T>{}(v.get()));
        };
    auto                    equal_func =
        [](std::reference_wrapper<const T> lhs,
           std::reference_wrapper<const T> rhs) -> bool  {
            return(lhs.get() == rhs.get());
        };

    using unset_t = DFUnorderedSet<typename std::reference_wrapper<T>::type,
                                   decltype(hash_func),
                                   decltype(equal_func)>;

    unset_t         table (vec.size(), hash_func, equal_func);
    bool            counted_nan = false;
    StlVecType<T>   result;

    result.reserve(vec.size() / 2);
    for (const auto &citer : vec) [[likely]]  {
        if (is_nan<T>(citer) && ! counted_nan)  {
            counted_nan = true;
            result.push_back(get_nan<T>());
            continue;
        }

        const auto  insert_ret = table.emplace(std::ref(citer));

        if (insert_ret.second)
            result.push_back(citer);
    }

    return(result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<hashable_equal ... Ts>
DataFrame<I, HeteroVector<std::size_t(H::align_value)>> DataFrame<I, H>::
duplication_mask (bool include_index, bool binary) const  {

    using res_t = DataFrame<I, HeteroVector<std::size_t(H::align_value)>>;

    res_t   new_df;

    new_df.load_index(indices_.begin(), indices_.end());

    const SpinGuard guard { lock_ };

    for (const auto &[name, idx] : column_list_) [[likely]]
        new_df.template create_column<int>(name.c_str(), false);

    const auto  thread_level {
        (indices_.size() < ThreadPool::MUL_THR_THHOLD)
            ? 0L : get_thread_level()
    };
    auto        lbd =
        [&new_df, this, include_index, binary]
        (const auto &begin, const auto &end) -> void  {
            for (auto citer { begin }; citer < end; ++citer)  {
                dup_mask_functor_<Ts ...>   functor {
                    citer->first.c_str(),
                    new_df,
                    new_df.indices_,
                    include_index,
                    binary
                };

                data_[citer->second].change(functor);
            }
        };

    if (thread_level > 2)  {
        auto    futuers {
            thr_pool_.parallel_loop<double>(
                column_list_.begin(), column_list_.end(), std::move(lbd))
        };

        for (auto &fut : futuers)  fut.get();
    }
    else  {
        lbd(column_list_.begin(), column_list_.end());
    }

    return (new_df);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T, typename MT>
typename DataFrame<I, H>::template StlVecType<MT> DataFrame<I, H>::
mask(const char *col_name, std::function<MT(const T &val)> &&mfunc) const  {

    using res_t = StlVecType<MT>;

    const auto      &column = get_column<T>(col_name);
    const size_type col_s = column.size();
    res_t           result(col_s);
    auto            lbd =
        [&column = std::as_const(column), &result, &mfunc]
        (size_type begin, size_type end) -> void  {
            for (auto i = begin; i < end; ++i)
                result[i] = mfunc(column[i]);
        };
    const auto      thread_level =
        (col_s < ThreadPool::MUL_THR_THHOLD) ? 0L : get_thread_level();

    if (thread_level > 2)  {
        auto    futuers = thr_pool_.parallel_loop<double>(size_type(0), col_s,
                                                          std::move(lbd));

        for (auto &fut : futuers)  fut.get();
    }
    else  {
        lbd(size_type(0), col_s);
    }

    return (result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T, typename ... Ts>
DataFrame<I, HeteroVector<std::size_t(H::align_value)>> DataFrame<I, H>::
get_reindexed(const char *col_to_be_index, const char *old_index_name) const  {

    using res_t = DataFrame<I, HeteroVector<std::size_t(H::align_value)>>;

    res_t           df;
    const auto      &new_idx = get_column<T>(col_to_be_index);
    const size_type new_idx_s = df.load_index(new_idx.begin(), new_idx.end());

    if (old_index_name)  {
        const auto      &curr_idx = get_index();
        const size_type col_s =
            curr_idx.size() >= new_idx_s ? new_idx_s : curr_idx.size();

        df.template load_column<IndexType>(
            old_index_name, { curr_idx.begin(), curr_idx.begin() + col_s });
    }

    const SpinGuard guard(lock_);

    for (const auto &[name, idx] : column_list_) [[likely]]  {
        if (name == col_to_be_index)  continue;

        create_col_functor_<res_t, Ts ...>  functor (name.c_str(), df);

        data_[idx].change(functor);
    }

    const auto  thread_level =
        (new_idx_s < ThreadPool::MUL_THR_THHOLD) ? 0L : get_thread_level();

    if (thread_level > 2)  {
        auto    lbd =
            [col_to_be_index = std::as_const(col_to_be_index),
             new_idx_s, &df, this]
            (const auto &begin, const auto &end) -> void  {
                for (auto citer = begin; citer < end; ++citer)  {
                    if (citer->first == col_to_be_index)  continue;

                    load_functor_<res_t, Ts ...>    functor(
                        citer->first.c_str(),
                        0,
                        new_idx_s,
                        df,
                        nan_policy::dont_pad_with_nans);

                    this->data_[citer->second].change(functor);
                }
            };

        auto    futuers =
            thr_pool_.parallel_loop<double>(column_list_.begin(),
                                            column_list_.end(),
                                            std::move(lbd));

        for (auto &fut : futuers)  fut.get();
    }
    else  {
        for (const auto &[name, idx] : column_list_) [[likely]]  {
            if (name == col_to_be_index)  continue;

            load_functor_<res_t, Ts ...>    functor(
                name.c_str(),
                0,
                new_idx_s,
                df,
                nan_policy::dont_pad_with_nans);

            data_[idx].change(functor);
        }
    }

    return (df);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T, typename ... Ts>
typename DataFrame<T, H>::View DataFrame<I, H>::
get_reindexed_view(const char *col_to_be_index, const char *old_index_name)  {

    using result_t = typename DataFrame<T, H>::View;

    result_t        result;
    auto            &new_idx = get_column<T>(col_to_be_index);
    const size_type new_idx_s = new_idx.size();

    result.indices_ = typename result_t::IndexVecType();
    result.indices_.set_begin_end_special(&(new_idx.front()),
                                          &(new_idx.back()));
    if (old_index_name)  {
        auto            &curr_idx = get_index();
        const size_type col_s =
            curr_idx.size() >= new_idx_s ? new_idx_s : curr_idx.size();

        result.template setup_view_column_<IndexType,
                                           typename IndexVecType::iterator>
            (old_index_name, { curr_idx.begin(), curr_idx.begin() + col_s });
    }

    const SpinGuard guard(lock_);

    for (const auto &[name, idx] : column_list_) [[likely]]  {
        if (name == col_to_be_index)  continue;

        view_setup_functor_<result_t, Ts ...>   functor (name.c_str(),
                                                         0,
                                                         new_idx_s,
                                                         result);

        data_[idx].change(functor);
    }

    return (result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T, typename ... Ts>
typename DataFrame<T, H>::ConstView
DataFrame<I, H>::
get_reindexed_view(const char *col_to_be_index,
                   const char *old_index_name) const  {

    using result_t = typename DataFrame<T, H>::ConstView;

    result_t        result;
    const auto      &new_idx = get_column<T>(col_to_be_index);
    const size_type new_idx_s = new_idx.size();

    result.indices_ = typename result_t::IndexVecType();
    result.indices_.set_begin_end_special(&(new_idx.front()),
                                          &(new_idx.back()));
    if (old_index_name)  {
        auto            &curr_idx = get_index();
        const size_type col_s =
            curr_idx.size() >= new_idx_s ? new_idx_s : curr_idx.size();

        result.template setup_view_column_<
                IndexType,
                typename IndexVecType::const_iterator>
            (old_index_name, { curr_idx.begin(), curr_idx.begin() + col_s });
    }

    const SpinGuard guard(lock_);

    for (const auto &[name, idx] : column_list_) [[likely]]  {
        if (name == col_to_be_index)  continue;

        view_setup_functor_<result_t, Ts ...>   functor (name.c_str(),
                                                         0,
                                                         new_idx_s,
                                                         result);

        data_[idx].change(functor);
    }

    return (result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename ... Ts>
DataFrame<I, HeteroVector<std::size_t(H::align_value)>> DataFrame<I, H>::
change_freq(size_type new_freq,
            [[maybe_unused]] time_frequency time_unit) const  {

    static_assert(numeric_or_DateTime<I>,
                  "convert_freq(): "
                  "Index type must be either a numeric or DateTime");

    DataFrame       result;
    IndexVecType    new_idx;

    if constexpr (std::is_same_v<I, DateTime>)  {
#ifdef HMDF_SANITY_EXCEPTIONS
        if (time_unit == time_frequency::not_valid)
            throw NotFeasible(
                "convert_freq(): "
                "Index type of DateTime must have a valid time unit");
#endif // HMDF_SANITY_EXCEPTIONS
        new_idx =
            gen_datetime_index(
                indices_.front().string_format(DT_FORMAT::DT_TM2).c_str(),
                indices_.back().string_format(DT_FORMAT::DT_TM2).c_str(),
                time_unit,
                long(new_freq),
                indices_.front().get_timezone());
    }
    else  {
#ifdef HMDF_SANITY_EXCEPTIONS
        if (time_unit != time_frequency::not_valid)
            throw NotFeasible(
                "convert_freq(): "
                "Index type of numeric must have a not_valid time unit");
#endif // HMDF_SANITY_EXCEPTIONS

        new_idx =
            gen_sequence_index(indices_.front(),
                               indices_.back(),
                               long(new_freq));
    }
    new_idx.push_back(indices_.back());
    result.load_index(std::move(new_idx));

    const SpinGuard guard(lock_);

    for (const auto &[name, idx] : column_list_) [[likely]]  {
        change_freq_functor_<Ts ...>    functor (
            name.c_str(), result, get_index());

        data_[idx].change(functor);
    }

    return(result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename ... Ts>
typename DataFrame<I, H>::template StlVecType<
    std::tuple<typename DataFrame<I, H>::ColNameType,
               typename DataFrame<I, H>::size_type,
               std::type_index>>
DataFrame<I, H>::get_columns_info () const  {

    StlVecType<std::tuple<ColNameType, size_type, std::type_index>> result;

    result.reserve(column_list_.size());

    const SpinGuard guard(lock_);

    for (const auto &[name, idx] : column_list_) [[likely]]  {
        columns_info_functor_<Ts ...>   functor (result, name.c_str());

        data_[idx].change(functor);
    }

    return (result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename ... Ts>
DataFrame<std::string, H>
DataFrame<I, H>::describe() const  {

    DataFrame<std::string, HeteroVector<align_value>>   result;

    result.load_index(describe_index_col.begin(), describe_index_col.end());

    const SpinGuard guard(lock_);

    for (const auto &[name, idx] : column_list_) [[likely]]  {
        describe_functor_<Ts ...>   functor (name.c_str(), result);

        data_[idx].change(functor);
    }

    return (result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
bool DataFrame<I, H>::
pattern_match(const char *col_name,
              pattern_spec pattern,
              double epsilon) const  {

    const auto  &col = get_column<T>(col_name);

    switch(pattern)  {
    case pattern_spec::monotonic_increasing:
        return (is_monotonic_increasing(col));
    case pattern_spec::strictly_monotonic_increasing:
        return (is_strictly_monotonic_increasing(col));
    case pattern_spec::monotonic_decreasing:
        return (is_monotonic_decreasing(col));
    case pattern_spec::strictly_monotonic_decreasing:
        return (is_strictly_monotonic_decreasing(col));
    case pattern_spec::normally_distributed:
        return (is_normal(col, epsilon, false));
    case pattern_spec::standard_normally_distributed:
        return (is_normal(col, epsilon, true));
    case pattern_spec::lognormally_distributed:
        return (is_lognormal(col, epsilon));
    default:
        throw NotImplemented("pattern_match(): "
                             "Requested pattern is not implemented");
    }
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T, typename DF, typename F>
typename DataFrame<I, H>::template StlVecType<T> DataFrame<I, H>::
combine(const char *col_name, const DF &rhs, F &&functor) const requires
std::invocable<F &, const T &, const T &> &&
std::same_as<std::invoke_result_t<F &, const T &, const T &>, T>  {

    SpinGuard   guard (lock_);
    const auto  &lhs_col { combine_col_<T>(col_name) };
    const auto  &rhs_col { rhs.template combine_col_<T>(col_name) };

    guard.release();

    return (combine_loop_<T>(functor, lhs_col, rhs_col));
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T, typename DF1, typename DF2, typename F>
typename DataFrame<I, H>::template StlVecType<T> DataFrame<I, H>::
combine(const char *col_name,
        const DF1 &df1,
        const DF2 &df2,
        F &&functor) const requires
std::invocable<F &, const T &, const T &, const T &> &&
std::same_as<std::invoke_result_t<F &, const T &, const T &, const T &>, T>  {

    SpinGuard   guard (lock_);
    const auto  &lhs_col { combine_col_<T>(col_name) };
    const auto  &df1_col { df1.template combine_col_<T>(col_name) };
    const auto  &df2_col { df2.template combine_col_<T>(col_name) };

    guard.release();

    return (combine_loop_<T>(functor, lhs_col, df1_col, df2_col));
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T, typename DF1, typename DF2, typename DF3, typename F>
typename DataFrame<I, H>::template StlVecType<T> DataFrame<I, H>::
combine(const char *col_name,
        const DF1 &df1,
        const DF2 &df2,
        const DF3 &df3,
        F &&functor) const requires
std::invocable<F &, const T &, const T &, const T &, const T &> &&
std::same_as<std::invoke_result_t<F &, const T &, const T &,
                                       const T &, const T &>, T>  {

    SpinGuard   guard { lock_ };
    const auto  &lhs_col { combine_col_<T>(col_name) };
    const auto  &df1_col { df1.template combine_col_<T>(col_name) };
    const auto  &df2_col { df2.template combine_col_<T>(col_name) };
    const auto  &df3_col { df3.template combine_col_<T>(col_name) };

    guard.release();

    return (combine_loop_<T>(functor, lhs_col, df1_col, df2_col, df3_col));
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<StringOnly T>
StringStats
DataFrame<I, H>::get_str_col_stats(const char *col_name) const  {

    const auto              &col { get_column<T>(col_name) };
    size_type               total_chars { 0 };
    size_type               total_digits { 0 };
    size_type               total_alphabets { 0 };
    size_type               total_spaces { 0 };
    size_type               total_arithmetic { 0 };
    size_type               total_puncts { 0 };
    size_type               total_caps { 0 };
    size_type               total_line_feed { 0 };
    const I                 def_index { };
    StdVisitor<double, I>   std_size { };

    std_size.pre();
    for (const auto &str : col)  {
        size_type   this_size { 0 };
        const char  *my_str { nullptr };

        if constexpr (std::is_same_v<T, std::string> ||
                      std::is_same_v<T, VirtualString>)
            my_str = str.c_str();
        else
            my_str = str;

        for (auto c { my_str }; *c; ++c)  {
            this_size += 1;

            if (std::isalpha(*c))  {
                total_alphabets += 1;
                if (std::isupper(*c))
                    total_caps += 1;
            }
            else if (std::isdigit(*c))
                total_digits += 1;
            else if (*c == '\n')
                total_line_feed += 1;
            else if (std::isspace(*c))
                total_spaces += 1;
            else if (*c == '+' || *c == '-' || *c == '/' || *c == '*')
                total_arithmetic += 1;
            else
                total_puncts += 1;
        }
        std_size(def_index, static_cast<double>(this_size));
        total_chars += this_size;
    }
    std_size.post();

    StringStats result;

    result.avg_size = double(total_chars) / double(col.size());
    result.std_size = std_size.get_result();
    result.avg_alphabets = double(total_alphabets) / double(total_chars);
    result.avg_digits = double(total_digits) / double(total_chars);
    result.avg_caps = double(total_caps) / double(total_chars);
    result.avg_puncts = double(total_puncts) / double(total_chars);
    result.avg_spaces = double(total_spaces) / double(total_chars);
    result.avg_arithmetic = double(total_arithmetic) / double(total_chars);
    result.avg_line_feed = double(total_line_feed) / double(total_chars);
    return (result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T, typename C>
typename DataFrame<I, H>::size_type
DataFrame<I, H>::inversion_count(const char *col_name) const  {

    const auto      &col { get_column<T>(col_name) };
    const size_type col_s { col.size() };
    C               comp { };

    // A column that is already in order needs no allocation and no sorting.
    // This also covers empty and single element columns.
    //
    if (std::adjacent_find(col.begin(), col.end(),
                           [&comp](const T &lhs, const T &rhs) -> bool  {
                               return (comp(rhs, lhs));
                           }) == col.end())
        return (0);

    const long  thread_level {
        (col_s < ThreadPool::MUL_THR_THHOLD) ? 0L : get_thread_level()
    };

    // Strings are sorted as views and small trivial types by value.
    // Everything else is sorted through pointers, so no element is deep
    // copied.
    //
    constexpr bool  as_views {
        std::is_same_v<T, std::string> &&
        (std::is_same_v<C, std::less<T>> ||
         std::is_same_v<C, std::greater<T>> ||
         std::is_same_v<C, std::less_equal<T>>)
    };

    if constexpr (as_views)  {
        using view_comp_t = std::conditional_t<
            std::is_same_v<C, std::less<T>>,
            std::less<std::string_view>,
            std::conditional_t<std::is_same_v<C, std::greater<T>>,
                               std::greater<std::string_view>,
                               std::less_equal<std::string_view>>>;

        const auto  work {
            std::make_unique_for_overwrite<std::string_view[]>(col_s)
        };
        view_comp_t view_comp { };

        std::copy(col.begin(), col.end(), work.get());
        return (_count_inversions_(work.get(), col_s, view_comp,
                                   thread_level, thr_pool_));
    }
    else if constexpr (std::is_trivially_copyable_v<T> &&
                       std::is_default_constructible_v<T> &&
                       sizeof(T) <= 16)  {
        const auto  work { std::make_unique_for_overwrite<T[]>(col_s) };

        std::copy(col.begin(), col.end(), work.get());
        return (_count_inversions_(work.get(), col_s, comp,
                                   thread_level, thr_pool_));
    }
    else  {
        const auto  work { std::make_unique_for_overwrite<const T *[]>(col_s) };
        size_type   i { 0 };

        for (const auto &value : col)
            work[i++] = std::addressof(value);

        auto    ptr_comp {
            [comp](const T *lhs, const T *rhs) mutable -> bool  {
                return (comp(*lhs, *rhs));
            }
        };

        return (_count_inversions_(work.get(), col_s, ptr_comp,
                                   thread_level, thr_pool_));
    }
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<container T, typename ... Ts>
DataFrame<I, HeteroVector<std::size_t(H::align_value)>>
DataFrame<I, H>::explode(const char *col_name) const  {

    const auto  &col { get_column<T>(col_name) };
    size_type   total_cnt { 0 };

    for (const auto &cont : col)
        total_cnt += cont.size();

    StlVecType<size_type>   idx_mask;

    idx_mask.reserve(total_cnt);
    for (size_type i { 0 }; i < col.size(); ++i)
        idx_mask.insert(idx_mask.end(), col[i].size(), i);

    IndexVecType    new_index;

    new_index.reserve(total_cnt);
    for (size_type i { 0 }; i < total_cnt; ++i)
        new_index.push_back(indices_[idx_mask[i]]);

    DataFrame    result;

    result.load_index(std::move(new_index));

    if constexpr (is_mappish<T>::value)
        explode_helper_<
            std::pair<typename T::key_type, typename T::mapped_type>,
            decltype(col),
            Ts ...>
            (result, total_cnt, col_name, idx_mask, col);
    else
        explode_helper_<typename T::value_type, decltype(col), Ts ...>
            (result, total_cnt, col_name, idx_mask, col);

    return (result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename VAR_T, typename VAL_T>
DataFrame<I, HeteroVector<std::size_t(H::align_value)>>
DataFrame<I, H>::unpivot(const char *pvt_col_name,
                         std::vector<const char *> &&value_col_names,
                         const char *var_name,
                         const char *value_name) const  {

    using result_t = DataFrame<I, HeteroVector<std::size_t(H::align_value)>>;

    // get_column<T>() on a column that holds another type does not fail. It
    // silently creates (and leaves behind in this, possibly const, DataFrame)
    // an empty vector of type T. unpivot() would then return a block of NaNs
    // for it. So every requested column is verified, once, against
    // get_columns_info() which reports only vectors that really exist.
    //
    const auto  infos {
        [this]()  {
            if constexpr (std::is_same_v<VAR_T, VAL_T>)
                return (get_columns_info<VAL_T>());
            else
                return (get_columns_info<VAR_T, VAL_T>());
        }()
    };

#ifdef HMDF_SANITY_EXCEPTIONS
    const std::type_index   var_ti { typeid(VAR_T) };
    bool                    pvt_found { false };

    for (const auto &[col_name, col_size, col_type] : infos)
        if (col_type == var_ti && col_name == pvt_col_name)  {
            pvt_found = true;
            break;
        }
    if (! pvt_found)  {
        char    buffer [512];

        snprintf(buffer, sizeof(buffer) - 1,
                 "DataFrame::unpivot(): ERROR: Cannot find column '%s' of "
                 "the variable type",
                 pvt_col_name);
        throw ColNotFound (buffer);
    }
#endif // HMDF_SANITY_EXCEPTIONS

    // If the caller didn't name the value columns, take every non-empty column
    // that really holds VAL_T, except the pivoting column.
    //
    std::vector<ColNameType>    implicit_names;
    const std::type_index       val_ti { typeid(VAL_T) };

    if (value_col_names.empty())  {
        implicit_names.reserve(infos.size());
        for (const auto &[col_name, col_size, col_type] : infos)
            if (col_type == val_ti && col_size > 0 && col_name != pvt_col_name)
                implicit_names.push_back(col_name);
        value_col_names.reserve(implicit_names.size());
        for (const auto &nm : implicit_names)
            value_col_names.push_back(nm.c_str());
    }
    else  {
        std::unordered_set<std::string_view>    val_names;

        val_names.reserve(infos.size());
        for (const auto &[col_name, col_size, col_type] : infos)
            if (col_type == val_ti)
                val_names.insert(std::string_view(col_name.c_str()));
        for (const auto col_name : value_col_names)
            if (! val_names.contains(std::string_view(col_name)))  {
                char    buffer [512];

                snprintf(buffer, sizeof(buffer) - 1,
                         "DataFrame::unpivot(): ERROR: Cannot find column "
                         "'%s' of the value type",
                         col_name);
                throw ColNotFound (buffer);
            }
    }

    const size_type idx_s { indices_.size() };
    const size_type val_col_s { value_col_names.size() };
    const size_type new_col_s { idx_s * val_col_s };

    typename result_t::template ColumnVecType<IndexType>    new_idx;
    typename result_t::template ColumnVecType<std::string>  new_var_col;
    typename result_t::template ColumnVecType<VAR_T>        new_pvt_col;
    typename result_t::template ColumnVecType<VAL_T>        new_val_col;

    new_idx.reserve(new_col_s);
    new_var_col.reserve(new_col_s);
    new_pvt_col.reserve(new_col_s);
    new_val_col.reserve(new_col_s);

    {
        const auto      &pvt_col { get_column<VAR_T>(pvt_col_name) };
        const auto      pvt_pad { idx_s - pvt_col.size() };
        const SpinGuard guard { lock_ };

        for (const auto col_name : value_col_names)  {
            const auto  &val_col { get_column<VAL_T>(col_name, false) };

            new_idx.insert(new_idx.end(), indices_.begin(), indices_.end());
            new_var_col.insert(new_var_col.end(),
                               idx_s,
                               std::string(col_name));
            new_pvt_col.insert(new_pvt_col.end(),
                               pvt_col.begin(), pvt_col.end());
            if (pvt_pad > 0)
                new_pvt_col.insert(new_pvt_col.end(),
                                   pvt_pad,
                                   get_nan<VAR_T>());
            new_val_col.insert(new_val_col.end(),
                               val_col.begin(), val_col.end());
            if (idx_s > val_col.size())
                new_val_col.insert(new_val_col.end(),
                                   idx_s - val_col.size(),
                                   get_nan<VAL_T>());
        }
    }

    result_t    result;

    result.indices_ = std::move(new_idx);
    result.template load_column<VAR_T>(pvt_col_name,
                                       std::move(new_pvt_col),
                                       nan_policy::dont_pad_with_nans,
                                       false);
    result.template load_column<std::string>(var_name,
                                             std::move(new_var_col),
                                             nan_policy::dont_pad_with_nans,
                                             false);
    result.template load_column<VAL_T>(value_name,
                                       std::move(new_val_col),
                                       nan_policy::dont_pad_with_nans,
                                       false);
    return (result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename VAL_T, StringOnly C_T>
DataFrame<I, HeteroVector<std::size_t(H::align_value)>>
DataFrame<I, H>::pivot(const char *col_names_column,
                       std::vector<const char *> &&val_col_names) const  {

    using result_t = DataFrame<I, HeteroVector<std::size_t(H::align_value)>>;

    const auto      &col_names = get_column<C_T>(col_names_column);
    const size_type names_s { col_names.size() };

#ifdef HMDF_SANITY_EXCEPTIONS
    if (names_s <= 1)
        throw NotFeasible("pivot(): Names column is too short");
    if (column_list_.size() <= 1)
        throw NotFeasible("pivot(): DataFrame doesn't have enough columns");
#endif // HMDF_SANITY_EXCEPTIONS

    result_t    result;

    if (names_s == 0)  return (result);

    // The names column is made of consecutive blocks of the same name, one
    // block per new column. Each name that starts a new block is a new column.
    //
    auto    differs =
        [](const auto &lhs, const auto &rhs) -> bool  {
            if constexpr (std::is_same_v<C_T, const char *> ||
                          std::is_same_v<C_T, char *>)
                return (std::strcmp(lhs, rhs) != 0);
            else
                return (lhs != rhs);
        };

    std::vector<ColNameType>    new_col_names;

    new_col_names.push_back(col_names[0]);
    for (size_type i { 1 }; i < names_s; ++i)
        if (differs(col_names[i], col_names[i - 1])) [[unlikely]]
            new_col_names.push_back(col_names[i]);

    const size_type col_s { indices_.size() };
    const size_type new_col_size { new_col_names.size() };
    const size_type new_row_size { col_s / new_col_size };

#ifdef HMDF_SANITY_EXCEPTIONS
    if (new_row_size == 0 ||
        new_row_size * new_col_size != col_s ||
        names_s != col_s)
        throw NotFeasible("pivot(): Names column or index column size is not "
                          "multiple of repeating column names");
    for (size_type i { 0 }; i < new_col_size; ++i)  {
        const size_type start { i * new_row_size };

        for (size_type j { 1 }; j < new_row_size; ++j)
            if (differs(col_names[start + j], col_names[start]))
                throw NotFeasible("pivot(): Names column blocks are not of "
                                  "equal size");
        if (i > 0 && (! differs(col_names[start], col_names[start - 1])))
            throw NotFeasible("pivot(): Names column blocks are not of "
                              "equal size");
    }
    {
        std::unordered_set<std::string> seen;

        for (const auto &nm : new_col_names)
            if (! seen.insert(nm.c_str()).second)
                throw NotFeasible("pivot(): A name repeats in more than one "
                                  "block of the names column");
    }
#endif // HMDF_SANITY_EXCEPTIONS

    const size_type                             val_col_s {
        val_col_names.size()
    };
    std::vector<const ColumnVecType<VAL_T> *>   val_cols(val_col_s, nullptr);

    {
        const SpinGuard guard { lock_ };

        for (size_type h { 0 }; h < val_col_s; ++h)  {
            val_cols[h] = &(get_column<VAL_T>(val_col_names[h], false));
            if (val_cols[h]->size() < new_col_size * new_row_size)
                throw NotFeasible("pivot(): A value column is shorter than "
                                  "the names column");
        }
    }

    result.indices_.assign(indices_.begin(), indices_.begin() + new_row_size);

    // With one value column the new columns are named after the names in
    // col_names_column. With several, each is named "<name>_<value column>".
    //
    ColNameType new_name;

    for (size_type i { 0 }; i < new_col_size; ++i)  {
        const size_type start { i * new_row_size };

        for (size_type h { 0 }; h < val_col_s; ++h)  {
            const auto  first { val_cols[h]->begin() + start };

            if (val_col_s == 1)
                result.template load_column<VAL_T>(
                    new_col_names[i].c_str(),
                    typename result_t::template ColumnVecType<VAL_T>(
                        first, first + new_row_size),
                    nan_policy::dont_pad_with_nans,
                    false);
            else  {
                new_name = new_col_names[i].c_str();
                new_name += '_';
                new_name += val_col_names[h];
                result.template load_column<VAL_T>(
                    new_name.c_str(),
                    typename result_t::template ColumnVecType<VAL_T>(
                        first, first + new_row_size),
                    nan_policy::dont_pad_with_nans,
                    false);
            }
        }
    }

    return (result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<equality_default_construct ... Ts>
DataFrame<I, HeteroVector<std::size_t(H::align_value)>>
DataFrame<I, H>::difference(const DataFrame &other) const  {

#ifdef HMDF_SANITY_EXCEPTIONS
    if (indices_ != other.get_index())
        throw NotFeasible("difference(): "
                          "Self and other index columns are not identical");
#endif // HMDF_SANITY_EXCEPTIONS

    DataFrame           result;
    DFSet<size_type>    idx_set;

    {
        const SpinGuard guard(lock_);

        for (const auto &[name, idx] : column_list_) [[likely]]  {
            difference_functor_<Ts ...> functor(
                name.c_str(), other, result, idx_set);

            data_[idx].change(functor);
        }
    }

    IndexVecType    new_index(idx_set.size());

    for (size_type i { 0 }; const auto idx : idx_set)
        new_index[i++] = indices_[idx];
    result.load_index(std::move(new_index));

    return (result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
typename Matrix<T, matrix_orient::column_major>::scalar_ma_t
DataFrame<I, H>::
covariance_matrix(std::vector<const char *> &&col_names,
                  normalization_type norm_type) const  {

#ifdef HMDF_SANITY_EXCEPTIONS
    if (col_names.size() < 2)
        throw NotFeasible("covariance_matrix(): "
                          "You must specify at least two columns");
#endif // HMDF_SANITY_EXCEPTIONS

    const auto  data_mat {
        get_scaled_data_matrix_<T>(
            std::forward<std::vector<const char *>>(col_names),
            norm_type)
    };

    return (data_mat.covariance());
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
typename Matrix<T, matrix_orient::column_major>::scalar_ma_t DataFrame<I, H>::
pca_by_eigen(std::vector<const char *> &&col_names,
             const PCAParams params) const  {

#ifdef HMDF_SANITY_EXCEPTIONS
    if (params.num_comp_to_keep == 0 && params.pct_comp_to_keep < 0.01)
        throw NotFeasible("pca_by_eigen(): Parameters don't make sense");
    if (params.num_comp_to_keep > long(col_names.size()))
        throw NotFeasible("pca_by_eigen(): num_comp_to_keep > #input columns");
#endif // HMDF_SANITY_EXCEPTIONS

    using matrix_t = Matrix<T, matrix_orient::column_major>;
    using scalar_mat_t = typename matrix_t::scalar_ma_t;
    using data_t = scalar_mat_t::value_type;

    scalar_mat_t    var_cov;
    const auto      data_mat {
        get_scaled_data_matrix_<T>(
            std::forward<std::vector<const char *>>(col_names),
            params.norm_type)
    };

    // Get the covariance matrix of normalized data
    //
    if constexpr (matrix_t::IS_MD)
        var_cov = data_mat.get_flatten().covariance();
    else
        var_cov = data_mat.covariance();

    // Calculate Eigen space
    //
    Matrix<data_t, matrix_orient::row_major>    eigenvals;
    Matrix<data_t, matrix_orient::column_major> eigenvecs;

    var_cov.eigen_space(eigenvals, eigenvecs, true);

    // Keep the most significant columns
    //
    Matrix<data_t, matrix_orient::column_major> mod_evecs { };
    long                                        col_count { 0 };

    if (params.num_comp_to_keep > 0)  {
        col_count = params.num_comp_to_keep;
    }
    else  {
        data_t  ev_sum { 0 };

        for (long c { 0 }; c < eigenvals.cols(); ++c)
            ev_sum += std::abs(eigenvals(0, c));

        data_t  kept_sum { 0 };

        for (long c { eigenvals.cols() - 1 }; c >= 0; --c)  {
            kept_sum += std::abs(eigenvals(0, c));
            col_count += 1;
            if ((kept_sum / ev_sum) >= params.pct_comp_to_keep)  break;
        }
    }
    mod_evecs.resize(eigenvecs.rows(), col_count);
    for (long c { 0 }; c < col_count; ++c)  {
        const long  col { eigenvecs.cols() - c - 1 };

        for (long r { 0 }; r < eigenvecs.rows(); ++r)
            mod_evecs(r, c) = eigenvecs(r, col);
    }

    // Copy the data matrix
    //
    const auto  data_mat_no_norm {
        get_scaled_data_matrix_<T>(
            std::forward<std::vector<const char *>>(col_names),
            normalization_type::none)
    };

    // Return PCA
    //
    if constexpr (matrix_t::IS_MD)
        return (data_mat_no_norm.get_flatten() * mod_evecs);
    else
        return (data_mat_no_norm * mod_evecs);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
typename Matrix<T, matrix_orient::column_major>::scalar_ma_t DataFrame<I, H>::
fast_ica(std::vector<const char *> &&col_names,
         size_type num_ind_features,
         const ICAParams params) const  {

#ifdef HMDF_SANITY_EXCEPTIONS
    if (num_ind_features == 0)
        throw NotFeasible("fast_ica(): num_ind_features must be > 0");
#endif // HMDF_SANITY_EXCEPTIONS

    using matrix_t = Matrix<T, matrix_orient::column_major>;
    using scalar_ma_t = typename matrix_t::scalar_ma_t;
    using data_t = typename scalar_ma_t::value_type;
    using acc_t =
        std::conditional_t<std::is_same_v<data_t, float>, double, data_t>;
    using dist_t = std::normal_distribution<data_t>;

    // The data matrix, with multidimensional columns flattened
    //
    scalar_ma_t data {
        [this, &col_names]() -> scalar_ma_t  {
            auto    data_mat {
                get_scaled_data_matrix_<T>(
                    std::forward<std::vector<const char *>>(col_names),
                    normalization_type::none)
            };

            if constexpr (matrix_t::IS_MD)
                return (data_mat.get_flatten());
            else
                return (data_mat);
        }()
    };

#ifdef HMDF_SANITY_EXCEPTIONS
    if (num_ind_features > size_type(data.cols()))
        throw NotFeasible(
            "fast_ica(): num_ind_features must be <= number of "
            "flattened columns");
#endif // HMDF_SANITY_EXCEPTIONS

    if (params.center)  data.center();
    data.whiten(/*do_center=*/ false);

    const long      samples { data.rows() };
    const long      features { data.cols() };
    const long      comps { long(num_ind_features) };
    std::mt19937    gen {
        (params.seed != seed_t(-1)) ? params.seed : std::random_device { }()
    };
    dist_t          dist { data_t(0), data_t(1) };
    scalar_ma_t     weight { comps, features };

    for (long col { 0 }; col < features; ++col)
        for (long row { 0 }; row < comps; ++row)
            weight(row, col) = dist(gen);

    // The rows are processed in fixed size chunks. The partial sums are added
    // in chunk order, so the result does not depend on the number of threads.
    //
    static constexpr long   CHUNK { 16384L };

    const long          chunks { (samples + CHUNK - 1L) / CHUNK };
    const long          thread_level {
        (chunks > 1 &&
         size_type(samples * features) >= ThreadPool::MUL_THR_THHOLD)
            ? get_thread_level() : 0L
    };
    std::vector<data_t> w(features);
    std::vector<data_t> w_new(features);
    std::vector<acc_t>  partial(chunks * (features + 1));
    const data_t        *z {
        (samples > 0 && features > 0) ? &(data(0, 0)) : nullptr
    };
    auto                pass =
        [z, samples, features, &w = std::as_const(w), &partial,
         type = params.nonlinearity]
        (long chunk_begin, long chunk_end) -> void  {
            for (long c { chunk_begin }; c < chunk_end; ++c)
                ica_pass_(z,
                          samples,
                          features,
                          w.data(),
                          type,
                          c * CHUNK,
                          std::min((c + 1) * CHUNK, samples),
                          partial.data() + c * (features + 1));
        };
    auto                run_pass =
        [&pass, &partial, chunks, thread_level, this]() -> void  {
            std::fill(partial.begin(), partial.end(), acc_t(0));
            if (thread_level > 2)  {
                const long                      step {
                    (chunks + thread_level - 1) / thread_level
                };
                std::vector<std::future<void>>  futures;

                futures.reserve(thread_level);
                for (long begin { 0 }; begin < chunks; begin += step)
                    futures.push_back(
                        thr_pool_.dispatch(false,
                                           pass,
                                           begin,
                                           std::min(begin + step, chunks)));

                // All tasks must be done with the buffers, before any
                // exception is allowed to leave
                //
                for (auto &fut : futures)  fut.wait();
                for (auto &fut : futures)  fut.get();
            }
            else  pass(0L, chunks);
        };
    auto                normalize =
        [](std::vector<data_t> &vec) -> void  {
            data_t  norm { 0 };

            for (const data_t val : vec)  norm += val * val;
            norm = std::sqrt(norm);
            for (data_t &val : vec)  val /= norm;
        };

    // Deflation: the independent components are found one at a time
    //
    for (long row { 0 }; row < comps; ++row)  {
        for (long col { 0 }; col < features; ++col)
            w[col] = weight(row, col);
        normalize(w);

        for (long iter { 0 }; iter < long(params.num_iter); ++iter)  {
            run_pass();

            // w_new = E[z * g(w'z)] - E[g'(w'z)] * w
            //
            acc_t   deriv_sum { 0 };

            for (long c { 0 }; c < chunks; ++c)
                deriv_sum += partial[c * (features + 1) + features];

            const data_t    deriv_mean { data_t(deriv_sum / acc_t(samples)) };

            for (long col { 0 }; col < features; ++col)  {
                acc_t   sum { 0 };

                for (long c { 0 }; c < chunks; ++c)
                    sum += partial[c * (features + 1) + col];
                w_new[col] = data_t(sum / acc_t(samples)) - deriv_mean * w[col];
            }

            // Remove the projections on the components already found
            //
            for (long prev { 0 }; prev < row; ++prev)  {
                data_t  proj { 0 };

                for (long col { 0 }; col < features; ++col)
                    proj += weight(prev, col) * w_new[col];
                for (long col { 0 }; col < features; ++col)
                    w_new[col] -= proj * weight(prev, col);
            }
            normalize(w_new);

            // w and -w are the same independent component, so the change
            // is measured up to sign.
            //
            data_t  diff { 0 };
            data_t  sum { 0 };

            for (long col { 0 }; col < features; ++col)  {
                const data_t    d { w[col] - w_new[col] };
                const data_t    a { w[col] + w_new[col] };

                diff += d * d;
                sum += a * a;
            }
            w.swap(w_new);
            if (std::sqrt(std::min(diff, sum)) < params.epsilon)  break;
        }

        for (long col { 0 }; col < features; ++col)
            weight(row, col) = w[col];
    }

    // Extract independent components
    //
    return (data * weight.transpose());
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
KNNResult<T> DataFrame<I, H>::
knn(std::vector<const char *> &&col_names,
    const std::vector<T> &target,
    size_type k,
    typename KNNDistFunc<T>::func_t &&dfunc) const  {

#ifdef HMDF_SANITY_EXCEPTIONS
    if (target.size() != col_names.size())
        throw NotFeasible(
            "knn(): Target dimension must equal number of features");
#endif // HMDF_SANITY_EXCEPTIONS

    size_type                               col_s { indices_.size() };
    const size_type                         fet_s { col_names.size() };
    std::vector<const ColumnVecType<T> *>   columns(fet_s, nullptr);

    {
        SpinGuard   guard { lock_ };

        for (size_type i { 0 }; i < fet_s; ++i)  {
            columns[i] = &get_column<T>(col_names[i], false);
            if (columns[i]->size() < col_s) [[unlikely]]
                col_s = columns[i]->size();
        }
    }

#ifdef HMDF_SANITY_EXCEPTIONS
    if (k > col_s || k == 0)
        throw NotFeasible("knn(): k must be > 0 and <= number of data rows");
#endif // HMDF_SANITY_EXCEPTIONS

    if (k == 0 || col_s == 0)  return (KNNResult<T> { });

    // Pairs compare by distance first and then by row index, so equidistant
    // rows are always ranked in row order
    //
    using dist_t = std::pair<double, size_type>;
    using dist_vec_t = std::vector<dist_t>;

    // Keep only the k smallest entries, in no particular order
    //
    const auto  keep_k =
        [k](dist_vec_t &vec) -> void  {
            if (vec.size() > k)  {
                std::nth_element(vec.begin(), vec.begin() + (k - 1), vec.end());
                vec.resize(k);
            }
        };

    // Returns the (up to) k nearest rows in [begin, end)
    //
    const auto  scan =
        [&columns = std::as_const(columns), &target = std::as_const(target),
         &dfunc = std::as_const(dfunc), &keep_k, k, fet_s]
        (size_type begin, size_type end) -> dist_vec_t  {
            const size_type rows { end - begin };

            // Candidates are collected in a buffer of about 2k entries. Each
            // time it fills up, it is cut back to the k best, and the k-th
            // best distance becomes the bar that later rows must beat.
            // This is amortized O(1) per row and O(k) memory
            //
            const size_type capacity {
                k < rows / 2 ? std::max(k * 2, size_type(64)) : rows + 1
            };
            dist_vec_t      best;
            double          limit { 0 };
            bool            has_limit { false };

            best.reserve(std::min(capacity, rows));

            const auto  offer =
                [&](double dist, size_type row) -> void  {
                    if (! has_limit || dist < limit)  {
                        best.emplace_back(dist, row);
                        if (best.size() == capacity) [[unlikely]]  {
                            keep_k(best);
                            limit = best[k - 1].first;
                            has_limit = true;
                        }
                    }
                };

            if (dfunc)  {  // User supplied distance function
                std::vector<T>  feature(fet_s);

                for (size_type i { begin }; i < end; ++i)  {
                    for (size_type j { 0 }; j < fet_s; ++j)
                        feature[j] = (*(columns[j]))[i];
                    offer(dfunc(feature, target), i);
                }
            }
            else  {
                // Default Euclidean distance. It is calculated directly from
                // the columns, a block of rows and one column at a time,
                // without copying any data. Squared distances rank the same
                // as distances, so there is no need for square roots
                //
                using data_t = typename KNNDistFunc<T>::data_t;
                using acc_t = std::common_type_t<data_t, double>;

                constexpr size_type BLOCK { 512 };
                acc_t               sums[BLOCK];

                for (size_type start { begin }; start < end; start += BLOCK)  {
                    const size_type len { std::min(BLOCK, end - start) };

                    std::fill_n(sums, len, acc_t(0));
                    for (size_type j { 0 }; j < fet_s; ++j)  {
                        const auto  &column { *(columns[j]) };
                        const auto  &tval { target[j] };

                        if constexpr (! KNNDistFunc<T>::IS_MD)  {
                            const acc_t t { static_cast<acc_t>(tval) };

                            for (size_type r { 0 }; r < len; ++r)  {
                                const acc_t diff {
                                    static_cast<acc_t>(column[start + r]) - t
                                };

                                sums[r] += diff * diff;
                            }
                        }
                        else  {
                            for (size_type r { 0 }; r < len; ++r)  {
                                const auto  &xval { column[start + r] };
                                acc_t       sum { sums[r] };

                                for (std::size_t d { 0 };
                                     d < xval.size(); ++d)  {
                                    const acc_t diff {
                                        static_cast<acc_t>(xval[d]) -
                                        static_cast<acc_t>(tval[d])
                                    };

                                    sum += diff * diff;
                                }
                                sums[r] = sum;
                            }
                        }
                    }
                    for (size_type r { 0 }; r < len; ++r)
                        offer(static_cast<double>(sums[r]), start + r);
                }
            }

            keep_k(best);
            return (best);
        };

    const auto  thread_level { col_s < 60'000 ? 0L : get_thread_level() };
    dist_vec_t  nearest;

    if (thread_level > 2)  {
        auto    futures {
            thr_pool_.parallel_loop<dist_t>(size_type(0), col_s, scan)
        };

        // All tasks must be done before anything can be thrown, because they
        // refer to local variables
        //
        for (auto &fut : futures)  fut.wait();
        for (auto &fut : futures)  {
            const auto  part { fut.get() };

            nearest.insert(nearest.end(), part.begin(), part.end());
        }
        keep_k(nearest);
    }
    else
        nearest = scan(size_type(0), col_s);

    std::sort(nearest.begin(), nearest.end());

    KNNResult<T>    result(nearest.size());

    for (size_type i { 0 }; i < nearest.size(); ++i) {
        auto    &item { result[i] };

        item.second = nearest[i].second;  // original row index
        item.first.reserve(fet_s);
        for (size_type j { 0 }; j < fet_s; ++j)
            item.first.push_back((*(columns[j]))[item.second]);
    }
    return (result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
std::tuple<typename Matrix<T, matrix_orient::column_major>::scalar_ma_t,  // U
           typename Matrix<T, matrix_orient::column_major>::scalar_ma_t,  // S
           typename Matrix<T, matrix_orient::column_major>::scalar_ma_t>  // V
DataFrame<I, H>::
compact_svd(std::vector<const char *> &&col_names,
            normalization_type norm_type) const  {

    using col_mat_t =
        typename Matrix<T, matrix_orient::column_major>::scalar_ma_t;

    // Copy the data matrix
    //
    const auto  scaled_data_mat =
        get_scaled_data_matrix_<T>(
            std::forward<std::vector<const char *>>(col_names),
            norm_type);
    col_mat_t   U;
    col_mat_t   S;
    col_mat_t   V;

    if constexpr (scaled_data_mat.IS_MD)
        scaled_data_mat.get_flatten().svd(U, S, V, true);
    else
        scaled_data_mat.svd(U, S, V, true);

    return (std::make_tuple(std::move(U), std::move(S), std::move(V)));
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
CanonCorrResult<double> DataFrame<I, H>::
canon_corr(std::vector<const char *> &&X_col_names,
           std::vector<const char *> &&Y_col_names) const  {

    using col_mat_t = Matrix<T, matrix_orient::column_major>;

    size_type                               min_col_s { indices_.size() };
    std::vector<const ColumnVecType<T> *>   columns
        (X_col_names.size() + Y_col_names.size(), nullptr);
    SpinGuard                               guard { lock_ };

    for (size_type i { 0 }; i < X_col_names.size(); ++i)  {
        columns[i] = &get_column<T>(X_col_names[i], false);
        if (columns[i]->size() < min_col_s)
            min_col_s = columns[i]->size();
    }
    for (size_type i { 0 }; i < Y_col_names.size(); ++i)  {
        const size_type idx { i + X_col_names.size() };

        columns[idx] = &get_column<T>(Y_col_names[i], false);
        if (columns[idx]->size() < min_col_s)
            min_col_s = columns[idx]->size();
    }
    guard.release();

    const size_type p { X_col_names.size() };
    const size_type col_num { p + Y_col_names.size() };
    col_mat_t       Z { long(min_col_s), long(col_num) };

    for (size_type i { 0 }; i < col_num; ++i)
        Z.set_column(columns[i]->begin(), i);

    // X columns come first in Z, followed by Y columns
    //
    if constexpr (col_mat_t::IS_MD)  {
        auto    flat { Z.get_flatten() };

        return (canon_corr_imp_(flat,
                                long(p) * (flat.cols() / long(col_num))));
    }
    else
        return (canon_corr_imp_(Z, long(p)));
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
std::vector<scalar_t<T>> DataFrame<I, H>::
MC_station_dist(std::vector<const char *> &&col_names,
                bool build_trans_cols,
                size_type bins,
                size_type max_iter,
                double epsilon) const  {

    static constexpr bool   is_md { random_acc_cont<T> };

    using data_t = scalar_t<T>;
    using col_mat_t = Matrix<data_t, matrix_orient::column_major>;

    size_type                               cols_s { col_names.size() };
    size_type                               min_col_s { indices_.size() };
    std::vector<const ColumnVecType<T> *>   columns(cols_s, nullptr);

    {
        SpinGuard   guard { lock_ };

        for (size_type i { 0 }; i < cols_s; ++i)  {
            columns[i] = &get_column<T>(col_names[i], false);
            if (columns[i]->size() < min_col_s)
                min_col_s = columns[i]->size();
        }
    }

    col_mat_t   data_mat;

    if (build_trans_cols)  {
        min_col_s = columns[0]->size();
        if (bins == 0)  {
            if constexpr (is_md)  {
                const std::size_t   ndim { _num_dims_(columns[0]->front()) };
                const double        target_states {
                    std::max(2.0, double(min_col_s) / 10.0)
                };
                bins = size_type(
                    std::clamp(
                        std::size_t(std::pow(target_states, 1.0 /
                                             double(ndim))),
                        std::size_t(2),
                        std::size_t(50)));
            }
            else  {
                bins = size_type(
                    std::clamp(
                        std::size_t(std::ceil(
                            2.0 * std::pow(double(min_col_s), 1.0 / 3.0))),
                        std::size_t(2),
                        std::size_t(50)));
            }
        }

        if constexpr (is_md)  {
            // MD path: each named column is a full observation sequence
            // of N-D points. _build_transition_column_ returns the entire
            // num_states x num_states matrix flattened row-major.
            // Multiple columns are averaged into a single transition matrix.
            //
#ifdef HMDF_SANITY_EXCEPTIONS
            if (columns[0]->empty())
                throw NotFeasible("MC_station_dist(): MD column is empty");
#endif // HMDF_SANITY_EXCEPTIONS

            // Derive num_states from the first column's first observation.
            //
            const std::size_t   ndim { _num_dims_(columns[0]->front()) };
            std::size_t         num_states { 1 };

            for (std::size_t d { 0 }; d < ndim; ++d)  {
                if (num_states > std::size_t(10000) / bins)
                    throw NotFeasible(
                        "MC_station_dist(): state space too large; "
                        "reduce bins or number of dimensions");
                num_states *= bins;
            }

            // Accumulate prob matrices across all named columns, then
            // average. This lets the caller pass multiple independent
            // observation sequences for the same process.
            //
            std::vector<data_t> prob_sum(num_states * num_states, data_t(0));

            for (size_type i { 0 }; i < cols_s; ++i)  {
                const auto  prob {
                    _build_transition_column_(*columns[i], bins)
                };

                for (std::size_t k { 0 }; k < prob_sum.size(); ++k)
                    prob_sum[k] += prob[k];
            }

            const data_t    inv { data_t(1) / data_t(cols_s) };

            for (auto &v : prob_sum)  v *= inv;

            // Load the averaged matrix into data_mat column by column.
            // prob_sum is row-major, set_column expects a contiguous
            // column slice — extract each column explicitly.
            //
            data_mat.resize(long(num_states), long(num_states));
            for (std::size_t j { 0 }; j < num_states; ++j)  {
                std::vector<data_t> col_data(num_states);

                for (std::size_t r { 0 }; r < num_states; ++r)
                    col_data[r] = prob_sum[r * num_states + j];
                data_mat.set_column(col_data.begin(), long(j));
            }
            cols_s = num_states;
        }
        else  {
            const auto      col0  {
                _build_transition_column_(*columns[0], bins)
            };
            const size_type col0_s {
                size_type(std::sqrt(double(col0.size())))
            };
            auto            load_prob =
                [col0_s, &data_mat](const std::vector<data_t> &prob) -> void  {
                    for (size_type j { 0 }; j < col0_s; ++j)  {
                        std::vector<data_t> col_data(col0_s);

                        for (size_type r { 0 }; r < col0_s; ++r)
                            col_data[r] = prob[r * col0_s + j];
                        data_mat.set_column(col_data.begin(), long(j));
                    }
                };

            data_mat.resize(long(col0_s), long(col0_s));
            load_prob(col0);
            for (size_type i { 1 }; i < cols_s; ++i)
                load_prob(_build_transition_column_(*columns[i], bins));

            cols_s = col0_s;
        }
    }
    else if constexpr (! is_md)  {
        // Pre-built path: caller has already loaded a square transition
        // matrix as named columns.  Scalar and MD are identical here —
        // the matrix is already data_t regardless of original T.
        //
#ifdef HMDF_SANITY_EXCEPTIONS
        if (cols_s != min_col_s)
            throw NotFeasible("MC_station_dist(): The matrix must be squared");
#endif // HMDF_SANITY_EXCEPTIONS
        data_mat.resize(long(cols_s), long(cols_s));
        for (size_type i { 0 }; i < cols_s; ++i)
            data_mat.set_column(columns[i]->begin(), long(i));
    }
    else  {
        static_assert(true, "MC_station_dist(): If user has already built the "
                            "transition columns, than the type T must be "
                            "scalar");
    }

    // Power iteration
    //
    std::vector<data_t> result;
    col_mat_t           pi { 1L, long(cols_s), data_t(1) / data_t(cols_s) };
    auto                normalize =
        [](auto &mat) -> void  {
            data_t  sum { 0 };

            for (long c { 0 }; c < mat.cols(); ++c)
                sum += mat(0, c);
            for (long c { 0 }; c < mat.cols(); ++c)
                mat(0, c) /= sum;
        };

    for (size_type i { 0 }; i < max_iter; ++i)  {
        auto    new_pi { pi * data_mat };

        normalize(new_pi);
        if (double((new_pi - pi).norm()) < epsilon)  {
            result.resize(pi.cols());
            for (long c { 0 }; c < pi.cols(); ++c)
                result[c] = pi(0, c);
            break;
        }
        pi = std::move(new_pi);
    }

    return (result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
std::pair<typename DataFrame<I, H>::size_type,
          typename DataFrame<I, H>::size_type>
DataFrame<I, H>::fl_valid_index(const char *col_name) const  {

    using result_t = std::pair<size_type, size_type>;

    const ColumnVecType<T>  *col { nullptr };

    if (! ::strcmp(col_name, DF_INDEX_COL_NAME))
        col = (const ColumnVecType<T> *) &(get_index());
    else
        col = (const ColumnVecType<T> *) &(get_column<T>(col_name));

    result_t    result { 0, 0 };

    if (! col->empty())  {
        size_type   idx { 0 };
        bool        found { false };

        for (const auto &val : *col)  {
            if (! is_nan<T>(val))  {
                result.first = idx;
                found = true;
                break;
            }
            idx += 1;
        }

        if (found)  {
            idx = col->size() - 1;
            for (const auto &val : *col | std::views::reverse)  {
                if (! is_nan<T>(val))  {
                    result.second = idx;
                    break;
                }
                idx -= 1;
            }
        }
    }

    return (result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<typename T>
std::vector<std::vector<std::string>>
DataFrame<I, H>::kshape_groups(const std::vector<const char *> &col_names,
                               long k,
                               const KShapeParams<T> params) const  {

    using data_t = typename KShapeParams<T>::data_t;
    using seed_t = typename KShapeParams<T>::seed_t;

    constexpr bool  IS_MD { KShapeParams<T>::IS_MD };
    const long      name_s { long(col_names.size()) };

#ifdef HMDF_SANITY_EXCEPTIONS
    if (k < 1 || k > name_s)
        throw DataFrameError("kshape_groups(): k must be between 1 and "
                             "the number of columns");
#endif // HMDF_SANITY_EXCEPTIONS

    std::vector<const ColumnVecType<T> *>   columns(name_s, nullptr);

    {
        const SpinGuard guard { lock_ };

        for (long i { 0 }; i < name_s; ++i)  {
            columns[i] = &get_column<T>(col_names[i], false);
#ifdef HMDF_SANITY_EXCEPTIONS
            if (columns[0]->size() != columns[i]->size())
                throw DataFrameError("kshape_groups(): "
                                     "All columns must be of the same size");
#endif // HMDF_SANITY_EXCEPTIONS
        }
    }

    const long  m { name_s > 0 ? long(columns[0]->size()) : 0L };
    long        n_dims { 1 };

    if constexpr (IS_MD)
        if (m > 0)  n_dims = long((*columns[0])[0].size());

    const _KShapeFFT_<data_t>   fft { m };
    const long                  len { fft.len };
    const long                  spec_s { n_dims * len };
    const long                  flat_s { n_dims * m };

    // Runs func(begin, end) over [0, count), in the thread-pool if the
    // amount of work justifies it
    //
    auto    run =
        [](long count, long work, const auto &func) -> void  {
            if (count > 1 && work >= 200'000L &&
                ThreadGranularity::get_thread_level() > 2)  {
                // The type argument only sets the block granularity. A type
                // wider than a cache line lets every item be split off
                //
                auto    futures {
                    ThreadGranularity::thr_pool_.
                        parallel_loop<std::array<char, 256>>(0L, count, func)
                };

                // Tasks refer to local data. All of them must be done before
                // an exception is allowed to unwind this frame
                //
                for (auto &fut : futures)  fut.wait();
                for (auto &fut : futures)  fut.get();
            }
            else  func(0L, count);
        };

    // Normalize the columns once. Data is laid out per series, per dimension
    //
    std::vector<data_t>                     series(name_s * flat_s, data_t(0));
    std::vector<data_t>                     norms(name_s, data_t(0));
    NormalizeVisitor<T, char, align_value>  norm_v { params.norm_t };
    const std::vector<char>                 fake_index;

    for (long i { 0 }; i < name_s; ++i)  {
        norm_v.pre();
        norm_v(fake_index.begin(), fake_index.end(),
               columns[i]->begin(), columns[i]->end());
        norm_v.post();

        const auto  &result { norm_v.get_result() };
        data_t      *dst { series.data() + i * flat_s };
        const long  col_s { std::min(m, long(result.size())) };
        data_t      ss { 0 };

        for (long t { 0 }; t < col_s; ++t)
            for (long d { 0 }; d < n_dims; ++d)  {
                data_t  val;

                if constexpr (IS_MD)  val = result[t][d];
                else  val = result[t];
                dst[d * m + t] = val;
                ss += val * val;
            }
        if (ss > data_t(0))  norms[i] = std::sqrt(ss);
        else  // Constant column: it has no shape
            std::fill(dst, dst + flat_s, data_t(0));
    }

    // Every series is transformed only once
    //
    std::vector<data_t> spec_re(name_s * spec_s, data_t(0));
    std::vector<data_t> spec_im(name_s * spec_s, data_t(0));

    run(name_s, name_s * spec_s,
        [&](auto begin, auto end) -> void  {
            for (long i { begin }; i < end; ++i)
                for (long d { 0 }; d < n_dims; ++d)  {
                    data_t  *re { spec_re.data() + i * spec_s + d * len };
                    data_t  *im { spec_im.data() + i * spec_s + d * len };

                    std::copy_n(series.data() + i * flat_s + d * m, m, re);
                    fft.forward(re, im);
                }
        });

    // Initial assignment: random, but no cluster starts empty. std::mt19937
    // and this shuffle give the same result on all platforms
    //
    std::mt19937        gen {
        (params.seed != seed_t(-1)) ? params.seed : std::random_device{ }()
    };
    std::vector<long>   order(name_s);
    std::vector<long>   labels(name_s, 0L);
    std::vector<long>   shifts(name_s, 0L);
    std::vector<data_t> dists(name_s, data_t(0));

    std::iota(order.begin(), order.end(), 0L);
    for (long i { name_s - 1 }; i > 0; --i)
        std::swap(order[i], order[long(gen() % std::uint32_t(i + 1))]);
    for (long i { 0 }; i < name_s; ++i)
        labels[order[i]] = i % k;

    const bool          center {
        params.norm_t == normalization_type::z_score
    };
    const long          n_pairs { (k + 1) / 2 };
    std::vector<data_t> centroids(k * flat_s, data_t(0));
    std::vector<data_t> cent_norms(k, data_t(0));
    std::vector<data_t> pack_re(n_pairs * spec_s, data_t(0));
    std::vector<data_t> pack_im(n_pairs * spec_s, data_t(0));
    data_t              prev_inertia { std::numeric_limits<data_t>::max() };

    // Extract the shape of cluster c and put its spectrum in pack_re/im.
    // For even c that is the real slot, for odd c the imaginary one
    //
    auto    update_centroid =
        [&](long c) -> void  {
            std::vector<long>           members;
            std::vector<long>           m_shifts;
            std::vector<const data_t *> rows;
            std::vector<data_t>         work;
            std::vector<data_t>         own_re(spec_s), own_im(spec_s);
            std::vector<data_t>         wr(len), wi(len);
            data_t                      *cent { centroids.data() + c * flat_s };

            for (long i { 0 }; i < name_s; ++i)
                if (labels[i] == c)  {
                    members.push_back(i);
                    m_shifts.push_back(shifts[i]);
                }
            if (members.empty())  { cent_norms[c] = 0; return; }
            rows.resize(members.size());

            const long  rounds { std::max(params.shape_iter, 1L) };

            for (long round { 0 }; round < rounds; ++round)  {
                for (long d { 0 }; d < n_dims; ++d)  {
                    for (std::size_t r { 0 }; r < members.size(); ++r)
                        rows[r] =
                            series.data() + members[r] * flat_s + d * m;
                    _kshape_extract_shape_(rows, m_shifts, m, center,
                                           cent + d * m, work);
                }

                data_t  ss { 0 };

                for (long i { 0 }; i < flat_s; ++i)  ss += cent[i] * cent[i];
                cent_norms[c] = std::sqrt(ss);

                std::fill(own_re.begin(), own_re.end(), data_t(0));
                std::fill(own_im.begin(), own_im.end(), data_t(0));
                for (long d { 0 }; d < n_dims; ++d)  {
                    std::copy_n(cent + d * m, m, own_re.data() + d * len);
                    fft.forward(own_re.data() + d * len,
                                own_im.data() + d * len);
                }
                if (round + 1 == rounds)  break;

                // Re-align the members to the new centroid. If no alignment
                // moves, the centroid cannot change anymore
                //
                bool    moved { false };

                for (std::size_t r { 0 }; r < members.size(); ++r)  {
                    const long  off { members[r] * spec_s };

                    _kshape_cross_corr_(fft, n_dims,
                                        spec_re.data() + off,
                                        spec_im.data() + off,
                                        own_re.data(), own_im.data(),
                                        wr.data(), wi.data());

                    const long  shift {
                        _kshape_peak_(wr.data(), m, len).second
                    };

                    if (shift != m_shifts[r])  {
                        m_shifts[r] = shift;
                        moved = true;
                    }
                }
                if (! moved)  break;
            }

            // Pack as C1 + i * C2. C1 is written first, C2 is added to it
            //
            data_t  *qr { pack_re.data() + (c / 2) * spec_s };
            data_t  *qi { pack_im.data() + (c / 2) * spec_s };

            for (long i { 0 }; i < spec_s; ++i)  {
                if (c % 2 == 0)  { qr[i] += own_re[i]; qi[i] += own_im[i]; }
                else  { qr[i] -= own_im[i]; qi[i] += own_re[i]; }
            }
        };

    // Main K-Shape iteration
    //
    for (long iter { 0 }; iter < params.max_iter; ++iter)  {
        // Update centroids (shapes). The two clusters sharing a pack slot are
        // handled by the same task
        //
        std::fill(pack_re.begin(), pack_re.end(), data_t(0));
        std::fill(pack_im.begin(), pack_im.end(), data_t(0));
        run(n_pairs, name_s * spec_s,
            [&](auto begin, auto end) -> void  {
                for (long p { begin }; p < end; ++p)  {
                    update_centroid(2 * p);
                    if (2 * p + 1 < k)  update_centroid(2 * p + 1);
                }
            });

        const std::vector<long> prev_labels { labels };

        // Assign series to nearest centroid
        //
        run(name_s, name_s * n_pairs * spec_s,
            [&](auto begin, auto end) -> void  {
                std::vector<data_t> wr(len), wi(len);

                for (long i { begin }; i < end; ++i)  {
                    data_t  min_dist { std::numeric_limits<data_t>::max() };
                    long    best_cluster { 0 };
                    long    best_shift { 0 };

                    for (long p { 0 }; p < n_pairs; ++p)  {
                        _kshape_cross_corr_(fft, n_dims,
                                            spec_re.data() + i * spec_s,
                                            spec_im.data() + i * spec_s,
                                            pack_re.data() + p * spec_s,
                                            pack_im.data() + p * spec_s,
                                            wr.data(), wi.data());

                        for (long c { 2 * p };
                             c < std::min(2 * p + 2, k); ++c)  {
                            const data_t    denom {
                                norms[i] * cent_norms[c] * data_t(len)
                            };
                            data_t          dist { 1 };
                            long            shift { 0 };

                            if (denom > data_t(0))  {
                                const auto  [peak, lag] =
                                    _kshape_peak_(c % 2 == 0 ? wr.data()
                                                             : wi.data(),
                                                  m, len);

                                dist = data_t(1) - peak / denom;
                                shift = lag;
                            }
                            if (dist < min_dist)  {
                                min_dist = dist;
                                best_cluster = c;
                                best_shift = shift;
                            }
                        }
                    }
                    labels[i] = best_cluster;
                    shifts[i] = best_shift;
                    dists[i] = min_dist;
                }
            });

        // An empty cluster takes the series that fits its own cluster worst
        //
        std::vector<long>   sizes(k, 0L);

        for (const long label : labels)  sizes[label] += 1;
        for (long c { 0 }; c < k; ++c)  {
            if (sizes[c] != 0)  continue;

            long    worst { -1 };

            for (long i { 0 }; i < name_s; ++i)
                if (sizes[labels[i]] > 1 &&
                    (worst < 0 || dists[i] > dists[worst]))
                    worst = i;
            if (worst < 0)  break;
            sizes[labels[worst]] -= 1;
            sizes[c] = 1;
            labels[worst] = c;
            shifts[worst] = 0;
        }

        // Check convergence
        //
        const data_t    inertia {
            std::accumulate(dists.begin(), dists.end(), data_t(0))
        };

        if ((iter > 0 && labels == prev_labels) ||
            std::abs(prev_inertia - inertia) < params.epsilon)
            break;
        prev_inertia = inertia;
    }

    std::vector<std::vector<std::string>>   result(k);

    for (long i { 0 }; i < name_s; ++i)
        result[labels[i]].push_back(col_names[i]);

    return (result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<hashable_equal ROW_T, hashable_equal COL_T>
DataFrame<ROW_T, HeteroVector<std::size_t(H::align_value)>> DataFrame<I, H>::
crosstab(const char *row_col_name,
         const char *col_col_name,
         bool margins,
         crosstab_norm_policy norm_p) const  {

    // 1. Resolve both axis vectors (index or data column)
    //
    const ColumnVecType<ROW_T>  *row_vec { nullptr };
    const ColumnVecType<COL_T>  *col_vec { nullptr };

    {
        const SpinGuard guard { lock_ };

        if (! ::strcmp(row_col_name, DF_INDEX_COL_NAME))  {
            if constexpr (std::is_same_v<ROW_T, IndexType>)
                row_vec = reinterpret_cast<const ColumnVecType<ROW_T> *>(
                              &(get_index()));
            else
                throw NotFeasible("crosstab(): ROW_T must be the index type "
                                  "when the row axis is the index");
        }
        else
            row_vec = &(get_column<ROW_T>(row_col_name, false));

        if (! ::strcmp(col_col_name, DF_INDEX_COL_NAME))  {
            if constexpr (std::is_same_v<COL_T, IndexType>)
                col_vec = reinterpret_cast<const ColumnVecType<COL_T> *>(
                              &(get_index()));
            else
                throw NotFeasible("crosstab(): COL_T must be the index type "
                                  "when the column axis is the index");
        }
        else
            col_vec = &(get_column<COL_T>(col_col_name, false));
    }

    const size_type col_s { std::min(row_vec->size(), col_vec->size()) };
    const auto      &rv { *row_vec };
    const auto      &cv { *col_vec };

    // 2. One pass over the data. Every distinct row key and every distinct
    //    col key gets a first-seen ordinal, and every datapoint remembers
    //    the ordinals of its row key and its col key. A datapoint where
    //    either key is NaN is skipped (it gets the skip ordinal) and does not
    //    register any key. This is O(n) hashing, no sorting of datapoints.
    //
    constexpr size_type                 skip { ~size_type(0) };
    DFUnorderedMap<ROW_T, size_type>    row_ids;
    DFUnorderedMap<COL_T, size_type>    col_ids;
    StlVecType<size_type>               row_first;  // Position of first
    StlVecType<size_type>               col_first;  // occurrence of an ordinal
    StlVecType<size_type>               row_ord(col_s);
    StlVecType<size_type>               col_ord(col_s);

    {
        const ROW_T *last_r { nullptr };
        const COL_T *last_c { nullptr };
        size_type   last_rid { 0 };
        size_type   last_cid { 0 };

        for (size_type i { 0 }; i < col_s; ++i) [[likely]]  {
            const ROW_T &r { rv[i] };
            const COL_T &c { cv[i] };

            if (is_nan<ROW_T>(r) || is_nan<COL_T>(c)) [[unlikely]]  {
                row_ord[i] = skip;
                continue;
            }

            // Consecutive repeats of a key are very common (sorted or
            // clustered data), so skip the hash lookup for them.
            //
            if (! (last_r && r == *last_r))  {
                const auto  [it, inserted] =
                    row_ids.try_emplace(r, row_first.size());

                if (inserted)  row_first.push_back(i);
                last_r = &r;
                last_rid = it->second;
            }
            row_ord[i] = last_rid;

            if (! (last_c && c == *last_c))  {
                const auto  [it, inserted] =
                    col_ids.try_emplace(c, col_first.size());

                if (inserted)  col_first.push_back(i);
                last_c = &c;
                last_cid = it->second;
            }
            col_ord[i] = last_cid;
        }
    }

    const size_type n_rows { row_first.size() };
    const size_type n_cols { col_first.size() };

    // 3. Sort only the distinct keys, not the datapoints. rank_r[ordinal]
    //    and rank_c[ordinal] are the positions in the sorted result.
    //
    StlVecType<size_type>   rank_r(n_rows);
    StlVecType<size_type>   rank_c(n_cols);
    StlVecType<ROW_T>       uniq_rows;
    StlVecType<COL_T>       uniq_cols;

    uniq_rows.reserve(n_rows + (margins ? 1 : 0));
    uniq_cols.reserve(n_cols);
    {
        StlVecType<size_type>   perm(n_rows);

        std::iota(perm.begin(), perm.end(), 0);
        std::ranges::sort(perm,
                          [&rv, &row_first](size_type a, size_type b) -> bool {
                              return (rv[row_first[a]] < rv[row_first[b]]);
                          });
        for (size_type k { 0 }; k < n_rows; ++k)  {
            rank_r[perm[k]] = k;
            uniq_rows.push_back(rv[row_first[perm[k]]]);
        }
    }
    {
        StlVecType<size_type>   perm(n_cols);

        std::iota(perm.begin(), perm.end(), 0);
        std::ranges::sort(perm,
                          [&cv, &col_first](size_type a, size_type b) -> bool {
                              return (cv[col_first[a]] < cv[col_first[b]]);
                          });
        for (size_type k { 0 }; k < n_cols; ++k)  {
            rank_c[perm[k]] = k;
            uniq_cols.push_back(cv[col_first[perm[k]]]);
        }
    }

    // 4. Result column names. String-like types are used directly;
    //    everything else goes through std::to_string(). Column names are
    //    truncated to ColNameType's capacity and a column loaded under an
    //    existing name silently replaces it, so distinct column-axis values
    //    that end up with the same name (floating point values with the same
    //    6 digits, long strings with a common prefix, a value "All" when
    //    margins are requested) would silently lose counts. Refuse instead.
    //
    StlVecType<ColNameType> names;

    names.reserve(n_cols + 1);
    for (size_type c { 0 }; c < n_cols; ++c)  {
        if constexpr (std::is_same_v<COL_T, std::string>)
            names.emplace_back(uniq_cols[c].c_str());
        else if constexpr (std::is_same_v<COL_T, const char *> ||
                           std::is_same_v<COL_T, char *>)
            names.emplace_back(uniq_cols[c]);
        else
            names.emplace_back(std::to_string(uniq_cols[c]).c_str());
    }
    if (margins)  names.emplace_back("All");

    {
        StlVecType<std::string_view>    sorted_names;

        sorted_names.reserve(names.size());
        for (const auto &nm : names)  sorted_names.emplace_back(nm.c_str());
        std::ranges::sort(sorted_names);
        if (std::ranges::adjacent_find(sorted_names) != sorted_names.end())
            throw NotFeasible("crosstab(): two column-axis values map to the "
                              "same result column name");
    }

    // 5. Count straight into the result columns (no intermediate matrix, so
    //    no extra copy of the table). Each column has room for the margin
    //    row, which is filled in below.
    //    columns[c][r] holds
    //    count(row_value=uniq_rows[r], col_value=uniq_cols[c])
    //
    const size_type                     out_rows { n_rows + (margins ? 1 : 0) };
    StlVecType<StlVecType<size_type>>   columns;

    columns.reserve(n_cols);
    for (size_type c { 0 }; c < n_cols; ++c)
        columns.emplace_back(out_rows, 0);

    {
        // Column data pointers by col ordinal, so the counting loop needs
        // no sorted-rank lookup and no vector indirection.
        //
        StlVecType<size_type *> by_ord(n_cols);

        for (size_type o { 0 }; o < n_cols; ++o)
            by_ord[o] = columns[rank_c[o]].data();

        for (size_type i { 0 }; i < col_s; ++i) [[likely]]  {
            if (row_ord[i] == skip) [[unlikely]]  continue;
            by_ord[col_ord[i]][rank_r[row_ord[i]]] += 1;
        }
    }

    // 6. Marginal totals (always size_type, before normalization)
    //
    StlVecType<size_type>   row_total(n_rows, 0);  // sum over cols
    StlVecType<size_type>   col_total(n_cols, 0);  // sum over rows
    size_type               grand_total { 0 };

    for (size_type c { 0 }; c < n_cols; ++c)  {
        const size_type *cp { columns[c].data() };
        size_type       sum { 0 };

        for (size_type r { 0 }; r < n_rows; ++r)  {
            row_total[r] += cp[r];
            sum += cp[r];
        }
        col_total[c] = sum;
        grand_total += sum;
    }

    // 7. Build the result DataFrame
    //    - index: uniq_rows  (+ NaN sentinel "All" row if margins)
    //    - columns: one per uniq_col value (+ "All" column if margins)
    //    - cell type: size_type when norm_p==none, else double
    //
    using res_t = DataFrame<ROW_T, HeteroVector<align_value>>;

    res_t   result;

    if (margins)  uniq_rows.push_back(get_nan<ROW_T>());
    result.indices_ = std::move(uniq_rows);

    const bool  do_norm { norm_p != crosstab_norm_policy::none };
    auto        divide =
        [](double raw, double denom) -> double  {
            return (denom > 0.0 ? (raw / denom) : 0.0);
        };

    // Writes one result column. src is the column's n_rows counts and tot is
    // the column's own total (the margin row). is_all is true for the "All"
    // column (row totals).
    //
    auto    write_col =
        [&](const ColNameType &cname, StlVecType<size_type> &&counts,
            size_type tot, bool is_all) -> void  {
            if (! do_norm)  {
                if (margins)  counts[n_rows] = tot;
                result.template load_column<size_type>(
                    cname.c_str(),
                    std::move(counts),
                    nan_policy::dont_pad_with_nans,
                    false);
                return;
            }

            StlVecType<double>  col_data;

            col_data.reserve(out_rows);
            if (norm_p == crosstab_norm_policy::all)  {
                const double    gt { static_cast<double>(grand_total) };

                for (size_type r { 0 }; r < n_rows; ++r)
                    col_data.push_back(
                        divide(static_cast<double>(counts[r]), gt));
                if (margins)
                    col_data.push_back(divide(static_cast<double>(tot), gt));
            }
            else if (norm_p == crosstab_norm_policy::row)  {
                for (size_type r { 0 }; r < n_rows; ++r)
                    col_data.push_back(
                        divide(static_cast<double>(counts[r]),
                               static_cast<double>(row_total[r])));
                if (margins)  // Margin row is divided by the grand total
                    col_data.push_back(
                        divide(static_cast<double>(tot),
                               static_cast<double>(grand_total)));
            }
            else  {  // column
                const double    ct {
                    static_cast<double>(is_all ? grand_total : tot)
                };

                for (size_type r { 0 }; r < n_rows; ++r)
                    col_data.push_back(
                        divide(static_cast<double>(counts[r]), ct));
                if (margins)  // Margin row is divided by the column total
                    col_data.push_back(divide(static_cast<double>(tot), ct));
            }
            result.template load_column<double>(
                cname.c_str(),
                std::move(col_data),
                nan_policy::dont_pad_with_nans,
                false);
        };

    for (size_type c { 0 }; c < n_cols; ++c)
        write_col(names[c], std::move(columns[c]), col_total[c], false);
    if (margins)  {
        StlVecType<size_type>   all_col(out_rows, 0);

        std::copy(row_total.begin(), row_total.end(), all_col.begin());
        write_col(names[n_cols], std::move(all_col), grand_total, true);
    }

    return (result);
}

// ----------------------------------------------------------------------------

template<typename I, typename H>
template<hashable_equal ROW_T, hashable_equal COL_T,
         typename VAL_T, visitor_t V>
DataFrame<ROW_T, HeteroVector<std::size_t(H::align_value)>> DataFrame<I, H>::
pivot_table(const char *row_col_name,
            const char *col_col_name,
            const char *val_col_name,
            V &&visitor) const  {

    // 1. Resolve all three source vectors (index or data column)
    //
    const ColumnVecType<ROW_T>  *row_vec { nullptr };
    const ColumnVecType<COL_T>  *col_vec { nullptr };
    const ColumnVecType<VAL_T>  *val_vec { nullptr };

    {
        const SpinGuard guard { lock_ };

        if (! ::strcmp(row_col_name, DF_INDEX_COL_NAME))
            row_vec = reinterpret_cast<const ColumnVecType<ROW_T> *>(
                          &(get_index()));
        else
            row_vec = &(get_column<ROW_T>(row_col_name, false));

        if (! ::strcmp(col_col_name, DF_INDEX_COL_NAME))
            col_vec = reinterpret_cast<const ColumnVecType<COL_T> *>(
                          &(get_index()));
        else
            col_vec = &(get_column<COL_T>(col_col_name, false));

        val_vec = &(get_column<VAL_T>(val_col_name, false));
    }

    const size_type col_s {
        std::min({ row_vec->size(), col_vec->size(), val_vec->size() })
    };
    const auto      &rv { *row_vec };
    const auto      &cv { *col_vec };
    const auto      &vv { *val_vec };

    // 2. One pass over the data. Every distinct row key and every distinct
    //    col key gets a first-seen ordinal, and every datapoint remembers
    //    the ordinals of its row key and its col key. This is O(n) hashing,
    //    no sorting of the datapoints.
    //
    DFUnorderedMap<ROW_T, size_type>    row_ids;
    DFUnorderedMap<COL_T, size_type>    col_ids;
    StlVecType<size_type>               row_first;  // Position of first
    StlVecType<size_type>               col_first;  // occurrence of an ordinal
    StlVecType<size_type>               cell_of(col_s);
    StlVecType<size_type>               col_ord(col_s);

    {
        const ROW_T *last_r { nullptr };
        const COL_T *last_c { nullptr };
        size_type   last_rid { 0 };
        size_type   last_cid { 0 };

        for (size_type i { 0 }; i < col_s; ++i)  {
            // Consecutive repeats of a key are very common (sorted or
            // clustered data), so skip the hash lookup for them.
            //
            if (! (last_r && rv[i] == *last_r))  {
                const auto  [it, inserted] =
                    row_ids.try_emplace(rv[i], row_first.size());

                if (inserted)  row_first.push_back(i);
                last_r = &(rv[i]);
                last_rid = it->second;
            }
            cell_of[i] = last_rid;

            if (! (last_c && cv[i] == *last_c))  {
                const auto  [it, inserted] =
                    col_ids.try_emplace(cv[i], col_first.size());

                if (inserted)  col_first.push_back(i);
                last_c = &(cv[i]);
                last_cid = it->second;
            }
            col_ord[i] = last_cid;
        }
    }

    const size_type n_rows { row_first.size() };
    const size_type n_cols { col_first.size() };

    // 3. Sort only the distinct keys, not the datapoints. rank_r[ordinal]
    //    and rank_c[ordinal] are the positions in the sorted result.
    //
    StlVecType<size_type>   rank_r(n_rows);
    StlVecType<size_type>   rank_c(n_cols);
    StlVecType<ROW_T>       uniq_rows;
    StlVecType<COL_T>       uniq_cols;

    uniq_rows.reserve(n_rows);
    uniq_cols.reserve(n_cols);
    {
        StlVecType<size_type>   perm(n_rows);

        std::iota(perm.begin(), perm.end(), 0);
        std::ranges::sort(perm,
                          [&rv, &row_first](size_type a, size_type b) -> bool  {
                              return (rv[row_first[a]] < rv[row_first[b]]);
                          });
        for (size_type k { 0 }; k < n_rows; ++k)  {
            rank_r[perm[k]] = k;
            uniq_rows.push_back(rv[row_first[perm[k]]]);
        }
    }
    {
        StlVecType<size_type>   perm(n_cols);

        std::iota(perm.begin(), perm.end(), 0);
        std::ranges::sort(perm,
                          [&cv, &col_first](size_type a, size_type b) -> bool  {
                              return (cv[col_first[a]] < cv[col_first[b]]);
                          });
        for (size_type k { 0 }; k < n_cols; ++k)  {
            rank_c[perm[k]] = k;
            uniq_cols.push_back(cv[col_first[perm[k]]]);
        }
    }

    // 4. Cell id = col_rank * n_rows + row_rank (column-major, so each result
    //    column is a contiguous run of cells). Counting sort the datapoints
    //    by cell id. The sort is stable, so inside a cell the datapoints stay
    //    in their original row order.
    //
    const size_type n_cells { n_rows * n_cols };

    for (size_type i { 0 }; i < col_s; ++i)
        cell_of[i] = rank_c[col_ord[i]] * n_rows + rank_r[cell_of[i]];

    StlVecType<size_type>   ends(n_cells + 1, 0);  // Cell end positions
    StlVecType<size_type>   order(col_s);          // Row positions by cell

    for (size_type i { 0 }; i < col_s; ++i)  ends[cell_of[i] + 1] += 1;
    for (size_type k { 0 }; k < n_cells; ++k)  ends[k + 1] += ends[k];
    for (size_type i { 0 }; i < col_s; ++i)  order[ends[cell_of[i]]++] = i;
    //
    // Now ends[k] is the end of cell k, and the end of cell k - 1 is its
    // beginning.

    // 5. Aggregate. Each cell's group goes through the visitor and the result
    //    is written straight into its place in the result column.
    //
    using data_t = typename V::result_type;

    const VAL_T                     empty_cell {
        static_cast<VAL_T>(get_nan<data_t>())
    };
    StlVecType<StlVecType<VAL_T>>   columns;

    columns.reserve(n_cols);
    for (size_type c { 0 }; c < n_cols; ++c)
        columns.emplace_back(n_rows, empty_cell);

    size_type   begin { 0 };

    for (size_type c { 0 }, cell { 0 }; c < n_cols; ++c)  {
        StlVecType<VAL_T>   &col { columns[c] };

        for (size_type r { 0 }; r < n_rows; ++r, ++cell)  {
            const size_type end { ends[cell] };

            if (end == begin)  continue;  // Missing combination

            visitor.pre();
            for (size_type k { begin }; k < end; ++k)
                visitor(indices_[order[k]], vv[order[k]]);
            visitor.post();
            col[r] = static_cast<VAL_T>(visitor.get_result());
            begin = end;
        }
    }

    // 6. Assemble the result DataFrame
    //
    // Column name helper: same logic as crosstab()
    //
    auto    col_name_of =
        [](const COL_T &val) -> ColNameType  {
            if constexpr (std::is_same_v<COL_T, std::string>)
                return (ColNameType(val.c_str()));
            else if constexpr (std::is_same_v<COL_T, const char *> ||
                               std::is_same_v<COL_T, char *>)
                return (ColNameType(val));
            else
                return (ColNameType(std::to_string(val).c_str()));
        };

    using res_t = DataFrame<ROW_T, HeteroVector<align_value>>;

    res_t   result;

    result.indices_ = std::move(uniq_rows);
    for (size_type c { 0 }; c < n_cols; ++c)
        result.template load_column<VAL_T>(col_name_of(uniq_cols[c]).c_str(),
                                           std::move(columns[c]),
                                           nan_policy::dont_pad_with_nans,
                                           false);

    return (result);
}

} // namespace hmdf

// ----------------------------------------------------------------------------

// Local Variables:
// mode:C++
// tab-width:4
// c-basic-offset:4
// End:
