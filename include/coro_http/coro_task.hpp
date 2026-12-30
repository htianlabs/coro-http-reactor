#ifndef CORO_HTTP_CORO_TASK_HPP_
#define CORO_HTTP_CORO_TASK_HPP_

#include <coroutine>
#include <exception>
#include <optional>
#include <utility>

namespace coro_http {

/// Lazy C++20 stackless coroutine `Task<T>` utilizing symmetric coroutine transfer
/// (`FinalAwaiter::await_suspend` returning `std::coroutine_handle<>`) so arbitrarily deep
/// sequential `co_await` chains execute in O(1) stack space without stack overflow.
template <typename T = void>
class [[nodiscard]] Task {
public:
    struct promise_type;
    using handle_type = std::coroutine_handle<promise_type>;

    struct FinalAwaiter {
        bool await_ready() const noexcept { return false; }

        template <typename Promise>
        std::coroutine_handle<> await_suspend(std::coroutine_handle<Promise> h) noexcept {
            if (h.promise().continuation) {
                return h.promise().continuation;
            }
            return std::noop_coroutine();
        }

        void await_resume() const noexcept {}
    };

    struct promise_type {
        std::optional<T> value{};
        std::exception_ptr exception{};
        std::coroutine_handle<> continuation{};

        Task get_return_object() noexcept {
            return Task{handle_type::from_promise(*this)};
        }

        std::suspend_always initial_suspend() const noexcept { return {}; }
        FinalAwaiter final_suspend() const noexcept { return {}; }

        template <typename U>
        void return_value(U&& v) {
            value.emplace(std::forward<U>(v));
        }

        void unhandled_exception() noexcept {
            exception = std::current_exception();
        }
    };

    explicit Task(handle_type h) noexcept : coro_(h) {}
    ~Task() noexcept {
        if (coro_) {
            coro_.destroy();
        }
    }

    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;

    Task(Task&& other) noexcept : coro_(std::exchange(other.coro_, nullptr)) {}
    Task& operator=(Task&& other) noexcept {
        if (this != &other) {
            if (coro_) {
                coro_.destroy();
            }
            coro_ = std::exchange(other.coro_, nullptr);
        }
        return *this;
    }

    bool await_ready() const noexcept {
        return !coro_ || coro_.done();
    }

    std::coroutine_handle<> await_suspend(std::coroutine_handle<> awaiting) noexcept {
        coro_.promise().continuation = awaiting;
        return coro_; // Symmetric transfer directly into child coroutine
    }

    T await_resume() {
        if (coro_.promise().exception) {
            std::rethrow_exception(coro_.promise().exception);
        }
        return std::move(*coro_.promise().value);
    }

    /// Drives a root `Task<T>` synchronously to completion when all inner suspension points are ready.
    T sync_wait() {
        if (coro_ && !coro_.done()) {
            coro_.resume();
        }
        return await_resume();
    }

private:
    handle_type coro_{nullptr};
};

template <>
class [[nodiscard]] Task<void> {
public:
    struct promise_type;
    using handle_type = std::coroutine_handle<promise_type>;

    struct FinalAwaiter {
        bool await_ready() const noexcept { return false; }

        std::coroutine_handle<> await_suspend(handle_type h) noexcept {
            if (h.promise().continuation) {
                return h.promise().continuation;
            }
            return std::noop_coroutine();
        }

        void await_resume() const noexcept {}
    };

    struct promise_type {
        std::exception_ptr exception{};
        std::coroutine_handle<> continuation{};

        Task get_return_object() noexcept {
            return Task{handle_type::from_promise(*this)};
        }

        std::suspend_always initial_suspend() const noexcept { return {}; }
        FinalAwaiter final_suspend() const noexcept { return {}; }
        void return_void() const noexcept {}
        void unhandled_exception() noexcept {
            exception = std::current_exception();
        }
    };

    explicit Task(handle_type h) noexcept : coro_(h) {}
    ~Task() noexcept {
        if (coro_) {
            coro_.destroy();
        }
    }

    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;

    Task(Task&& other) noexcept : coro_(std::exchange(other.coro_, nullptr)) {}
    Task& operator=(Task&& other) noexcept {
        if (this != &other) {
            if (coro_) {
                coro_.destroy();
            }
            coro_ = std::exchange(other.coro_, nullptr);
        }
        return *this;
    }

    bool await_ready() const noexcept { return !coro_ || coro_.done(); }

    std::coroutine_handle<> await_suspend(std::coroutine_handle<> awaiting) noexcept {
        coro_.promise().continuation = awaiting;
        return coro_;
    }

    void await_resume() {
        if (coro_.promise().exception) {
            std::rethrow_exception(coro_.promise().exception);
        }
    }

    void sync_wait() {
        if (coro_ && !coro_.done()) {
            coro_.resume();
        }
        await_resume();
    }

private:
    handle_type coro_{nullptr};
};

} // namespace coro_http

#endif // CORO_HTTP_CORO_TASK_HPP_
