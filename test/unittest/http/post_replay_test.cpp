#include "catch.hpp"

#include "http/http_test_helper.hpp"
#include "http/httpfs_client.hpp"

#ifndef _WIN32
#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <mutex>
#include <stdexcept>
#include <thread>

namespace duckdb {

namespace {

struct PostServerConfig {
	//! Answer the first request with a 307 to /moved
	bool redirect_first = false;
	//! Send the status line of that 307 before the body of the request arrived
	bool early_status = false;
	//! End the connection of this request without an answer (1-based, 0 = never)
	idx_t lost_answer = 0;
};

struct PostServerRequest {
	string method;
	string target;
	string body;
};

//! Answers requests on kept connections, one connection at a time
class PostServer {
public:
	explicit PostServer(PostServerConfig config_p) : config(config_p) {
		listener = socket(AF_INET, SOCK_STREAM, 0);
		if (listener < 0) {
			throw std::runtime_error("PostServer: no socket");
		}
		sockaddr_in address {};
		address.sin_family = AF_INET;
		address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
		socklen_t length = sizeof(address);
		if (bind(listener, reinterpret_cast<sockaddr *>(&address), sizeof(address)) != 0 ||
		    getsockname(listener, reinterpret_cast<sockaddr *>(&address), &length) != 0 || listen(listener, 8) != 0) {
			close(listener);
			throw std::runtime_error("PostServer: cannot listen");
		}
		port = ntohs(address.sin_port);
		try {
			worker = std::thread([this]() { Serve(); });
		} catch (...) {
			close(listener);
			throw;
		}
	}

	~PostServer() {
		stopped = true;
		worker.join();
		close(listener);
	}

	string Endpoint() const {
		return "127.0.0.1:" + to_string(port);
	}

	vector<PostServerRequest> Requests() const {
		std::lock_guard<std::mutex> guard(lock);
		return requests;
	}

private:
	//! Waits for data on a socket, false once the server is stopped
	bool WaitReadable(int fd) const {
		while (!stopped) {
			pollfd entry {fd, POLLIN, 0};
			if (poll(&entry, 1, 20) > 0) {
				return true;
			}
		}
		return false;
	}

	//! Reads one request with its body, false when the client ended the connection. A client that waits for the
	//! server before it sends the body gets the status line in early_status, or a 100.
	bool ReadRequest(int connection, PostServerRequest &request, const string &early_status) const {
		string data;
		char buffer[4096];
		bool headers_answered = false;
		while (true) {
			auto header_end = data.find("\r\n\r\n");
			if (header_end != string::npos) {
				auto headers = StringUtil::Lower(data.substr(0, header_end));
				if (!headers_answered && StringUtil::Contains(headers, "expect: 100-continue")) {
					Send(connection, early_status.empty() ? "HTTP/1.1 100 Continue\r\n\r\n" : early_status);
				}
				headers_answered = true;
				idx_t content_length = 0;
				auto field = headers.find("content-length:");
				if (field != string::npos) {
					content_length = NumericCast<idx_t>(std::stoll(data.substr(field + 15)));
				}
				if (data.size() >= header_end + 4 + content_length) {
					auto request_line = StringUtil::Split(data.substr(0, data.find("\r\n")), ' ');
					request.method = request_line[0];
					request.target = request_line.size() > 1 ? request_line[1] : string();
					request.body = data.substr(header_end + 4, content_length);
					return true;
				}
			}
			if (!WaitReadable(connection)) {
				return false;
			}
			auto count = recv(connection, buffer, sizeof(buffer), 0);
			if (count <= 0) {
				return false;
			}
			data.append(buffer, NumericCast<idx_t>(count));
		}
	}

	static void Send(int connection, const string &answer) {
		int flags = 0;
#ifdef MSG_NOSIGNAL
		flags = MSG_NOSIGNAL;
#endif
		idx_t sent = 0;
		while (sent < answer.size()) {
			auto count = send(connection, answer.data() + sent, answer.size() - sent, flags);
			if (count <= 0) {
				return;
			}
			sent += NumericCast<idx_t>(count);
		}
	}

	void Serve() {
		while (WaitReadable(listener)) {
			auto connection = accept(listener, nullptr, nullptr);
			if (connection < 0) {
				continue;
			}
#ifdef SO_NOSIGPIPE
			int no_sigpipe = 1;
			setsockopt(connection, SOL_SOCKET, SO_NOSIGPIPE, &no_sigpipe, sizeof(no_sigpipe));
#endif
			PostServerRequest request;
			while (true) {
				idx_t number;
				{
					std::lock_guard<std::mutex> guard(lock);
					number = requests.size() + 1;
				}
				const bool early_status = config.redirect_first && config.early_status && number == 1;
				if (!ReadRequest(connection, request, early_status ? REDIRECT_STATUS : string())) {
					break;
				}
				{
					std::lock_guard<std::mutex> guard(lock);
					requests.push_back(request);
				}
				if (number == config.lost_answer) {
					// the request arrived and would have run, its answer never leaves
					break;
				}
				if (config.redirect_first && number == 1) {
					Send(connection,
					     (early_status ? string() : REDIRECT_STATUS) + "Location: /moved\r\nContent-Length: 0\r\n\r\n");
				} else {
					Send(connection, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
				}
			}
			close(connection);
		}
	}

private:
	const string REDIRECT_STATUS = "HTTP/1.1 307 Temporary Redirect\r\n";
	PostServerConfig config;
	int listener = -1;
	uint16_t port = 0;
	std::thread worker;
	std::atomic<bool> stopped {false};
	mutable std::mutex lock;
	vector<PostServerRequest> requests;
};

const string POST_BODY = "statement";

static unique_ptr<HTTPResponse> Post(HTTPFSUtil &http_util, HTTPFSParams &params, unique_ptr<HTTPClient> &client,
                                     const string &url, string &answer, const HTTPHeaders &headers = HTTPHeaders()) {
	PostRequestInfo request(url, headers, params, const_data_ptr_cast(POST_BODY.data()), POST_BODY.size());
	request.try_request = true;
	auto response = http_util.Request(request, client);
	answer = request.buffer_out;
	return response;
}

static void RequirePosts(const PostServer &server, const vector<string> &targets) {
	auto requests = server.Requests();
	REQUIRE(requests.size() == targets.size());
	for (idx_t i = 0; i < targets.size(); i++) {
		REQUIRE(requests[i].method == "POST");
		REQUIRE(requests[i].target == targets[i]);
		REQUIRE(requests[i].body == POST_BODY);
	}
}

} // namespace

TEST_CASE("Curl does not send a POST again when its answer is lost on a reused connection", "[httpfs][curl][post]") {
	PostServerConfig config;
	config.lost_answer = 2;
	PostServer server(config);
	HTTPFSCurlUtil http_util(true);
	HTTPFSParams params(http_util);
	auto url = "http://" + server.Endpoint() + "/post";
	auto client = http_util.InitializeClient(params, "http://" + server.Endpoint());

	string answer;
	auto first = Post(http_util, params, client, url, answer);
	REQUIRE(first);
	REQUIRE(first->Success());
	REQUIRE(answer == "ok");

	// the server may have run the request, so the client reports the lost answer and leaves the decision to its caller
	auto second = Post(http_util, params, client, url, answer);
	REQUIRE(second);
	REQUIRE(second->HasRequestError());
	REQUIRE(StringUtil::Contains(second->GetRequestError(), "may have processed"));
	RequirePosts(server, {"/post", "/post"});
}

TEST_CASE("Curl sends the body of a redirected POST again", "[httpfs][curl][post]") {
	PostServerConfig config;
	config.redirect_first = true;
	PostServer server(config);
	HTTPFSCurlUtil http_util(true);
	HTTPFSParams params(http_util);
	auto url = "http://" + server.Endpoint() + "/post";
	auto client = http_util.InitializeClient(params, "http://" + server.Endpoint());

	string answer;
	auto response = Post(http_util, params, client, url, answer);
	REQUIRE(response);
	REQUIRE(response->Success());
	REQUIRE(answer == "ok");
	RequirePosts(server, {"/post", "/moved"});
}

TEST_CASE("Curl sends the body of a POST again when its redirect started before the body", "[httpfs][curl][post]") {
	PostServerConfig config;
	config.redirect_first = true;
	config.early_status = true;
	PostServer server(config);
	HTTPFSCurlUtil http_util(true);
	HTTPFSParams params(http_util);
	auto url = "http://" + server.Endpoint() + "/post";
	auto client = http_util.InitializeClient(params, "http://" + server.Endpoint());

	// the client waits a second for the server, gets only the status line, and sends the body after all
	HTTPHeaders headers;
	headers.Insert("Expect", "100-continue");
	string answer;
	auto response = Post(http_util, params, client, url, answer, headers);
	REQUIRE(response);
	REQUIRE(response->Success());
	REQUIRE(answer == "ok");
	RequirePosts(server, {"/post", "/moved"});
}

TEST_CASE("Curl does not send a redirected POST again when its answer is lost", "[httpfs][curl][post]") {
	PostServerConfig config;
	config.redirect_first = true;
	config.lost_answer = 2;
	PostServer server(config);
	HTTPFSCurlUtil http_util(true);
	HTTPFSParams params(http_util);
	auto url = "http://" + server.Endpoint() + "/post";
	auto client = http_util.InitializeClient(params, "http://" + server.Endpoint());

	string answer;
	auto response = Post(http_util, params, client, url, answer);
	REQUIRE(response);
	REQUIRE(response->HasRequestError());
	REQUIRE(StringUtil::Contains(response->GetRequestError(), "may have processed"));
	RequirePosts(server, {"/post", "/moved"});
}

} // namespace duckdb
#endif
