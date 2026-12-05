#include "TcpServer.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <iostream>
#include <mutex>
#include <sstream>

TcpServer::TcpServer(Exchange &engine, int port)
    : engine_(engine), port_(port), serverSocket_(-1), running_(false) {
  engine_.setTradeCallback([this](const std::vector<Trade> &trades) {
    for (const auto &trade : trades) {
      std::string symbol = engine_.getSymbolName(trade.symbolId);
      broadcastTrade(symbol, trade.price, trade.quantity);
    }
  });
}

TcpServer::~TcpServer() { stop(); }

bool TcpServer::start() {
  serverSocket_ = socket(AF_INET, SOCK_STREAM, 0);
  if (serverSocket_ < 0) {
    std::cerr << "Error creating socket\n";
    return false;
  }

  sockaddr_in serverAddr{};
  serverAddr.sin_family = AF_INET;
  serverAddr.sin_addr.s_addr = INADDR_ANY;
  serverAddr.sin_port = htons(port_);

  if (bind(serverSocket_, reinterpret_cast<struct sockaddr *>(&serverAddr),
           sizeof(serverAddr)) < 0) {
    std::cerr << "Error binding socket\n";
    return false;
  }

  if (listen(serverSocket_, 10) < 0) {
    std::cerr << "Error listening\n";
    return false;
  }

  running_ = true;
  std::cout << "Server started on port " << port_ << "\n";
  acceptThread_ = std::jthread(&TcpServer::acceptLoop, this);
  return true;
}

void TcpServer::stop() {
  running_ = false;
  if (serverSocket_ >= 0) {
    close(serverSocket_);
    serverSocket_ = -1;
  }
}

void TcpServer::acceptLoop() {
  while (running_) {
    sockaddr_in clientAddr{};
    socklen_t clientLen = sizeof(clientAddr);
    int clientSocket =
        accept(serverSocket_, reinterpret_cast<struct sockaddr *>(&clientAddr),
               &clientLen);

    if (clientSocket < 0) {
      if (running_) {
        std::cerr << "Error accepting connection\n";
      }
      continue;
    }

    std::cout << "New connection from " << inet_ntoa(clientAddr.sin_addr)
              << "\n";
    clientThreads_.emplace_back(&TcpServer::handleClient, this, clientSocket);
  }
}

void TcpServer::handleClient(int clientSocket) {
  std::array<char, 1024> buffer{};
  while (running_) {
    buffer.fill(0);
    ssize_t bytesRead = read(clientSocket, buffer.data(), buffer.size() - 1);

    if (bytesRead <= 0) {
      break;
    }

    std::string request(buffer.data());
    std::string response = processRequest(clientSocket, request);
    write(clientSocket, response.c_str(), response.length());
  }
  close(clientSocket);
  removeClient(clientSocket);
}

std::string TcpServer::processRequest(int clientSocket,
                                      const std::string &request) {
  std::stringstream ss(request);
  std::string command;
  ss >> command;

  if (command == "BUY" || command == "SELL") {
    std::string symbol;
    Quantity quantity = 0;
    Price price = 0;
    ss >> symbol >> quantity >> price;

    OrderSide side = (command == "BUY") ? OrderSide::Buy : OrderSide::Sell;

    static std::atomic<OrderId> nextId{1};
    OrderId id = nextId++;
    // Optional trailing token: account id. Defaults to a per-connection
    // identity so STP has a stable account key for demo clients.
    AccountId accountId = static_cast<AccountId>(clientSocket) + 1;
    if (ss.rdbuf()->in_avail() > 0) {
      ss >> accountId;
    }

    int32_t symbolId = engine_.registerSymbol(symbol, -1);

    Order order(id, accountId, symbolId, side, OrderType::Limit, price,
                quantity);

    engine_.submitOrder(order);
    // Orders are batched per producer thread; push this one through now so
    // a client that sends a single order is not left waiting for 255 more.
    engine_.flush();

    std::stringstream response;
    response << "ORDER_ACCEPTED_ASYNC " << id << "\n";
    return response.str();

  } else if (command == "CANCEL") {
    std::string symbol;
    OrderId id = 0;
    ss >> symbol >> id;
    AccountId accountId = static_cast<AccountId>(clientSocket) + 1;
    if (ss.rdbuf()->in_avail() > 0) {
      ss >> accountId;
    }
    int32_t symbolId = engine_.registerSymbol(symbol, -1);
    engine_.cancelOrder(symbolId, accountId, id);
    engine_.flush();
    return "CANCEL_REQUEST_SENT\n";

  } else if (command == "PRINT") {
    return "PRINT_REQUESTED_CHECK_SERVER_LOGS\n";

  } else if (command == "SUBSCRIBE") {
    std::string symbol;
    ss >> symbol;
    {
      std::lock_guard<std::mutex> lock(subscribersMutex_);
      subscribers_[symbol].push_back(clientSocket);
    }
    return "SUBSCRIBED " + symbol + "\n";

  } else if (command == "GET_BOOK") {
    std::string symbol;
    ss >> symbol;
    int32_t symbolId = engine_.registerSymbol(symbol, -1);

    // The book belongs to its shard's worker thread, so the snapshot is
    // formatted there (queued behind everything this connection has sent)
    // rather than read from this thread while matching is in progress.
    std::stringstream response;
    const bool ok = engine_.queryBook(symbolId, [&](const OrderBook &book) {
      const auto appendLevel = [&](Price price, OrderSide side) {
        const auto &level = book.getLevel(price, side);
        bool hasActive = false;
        int32_t slot = level.headSlot;
        while (slot >= 0) {
          const auto &order = level.orders[slot];
          if (order.quantity > 0) {
            response << " " << order.price << " " << order.quantity;
            hasActive = true;
          }
          slot = order.next;
        }
        return hasActive;
      };
      const size_t none = static_cast<size_t>(OrderBook::MAX_PRICE);

      response << "BOOK " << symbol << " BIDS";
      const auto &bidMask = book.getBidMask();
      int levels = 0;
      Price p = book.getBestBid();
      while (p > 0 && levels < 20) {
        const size_t np = bidMask.findFirstSetDown(static_cast<size_t>(p));
        if (np >= none || np == 0) break;
        p = static_cast<Price>(np);
        if (appendLevel(p, OrderSide::Buy)) levels++;
        p--;
      }

      response << " ASKS";
      const auto &askMask = book.getAskMask();
      levels = 0;
      p = book.getBestAsk();
      while (p != -1 && p < OrderBook::MAX_PRICE && levels < 20) {
        const size_t np = askMask.findFirstSet(static_cast<size_t>(p));
        if (np >= none) break;
        p = static_cast<Price>(np);
        if (appendLevel(p, OrderSide::Sell)) levels++;
        p++;
      }

      response << "\n";
    });
    if (!ok) {
      return "ERROR_NO_BOOK\n";
    }
    return response.str();
  }

  return "UNKNOWN_COMMAND\n";
}

void TcpServer::removeClient(int clientSocket) {
  std::lock_guard<std::mutex> lock(subscribersMutex_);
  for (auto &pair : subscribers_) {
    auto &clients = pair.second;
    clients.erase(std::remove(clients.begin(), clients.end(), clientSocket),
                  clients.end());
  }
}

void TcpServer::broadcastTrade(const std::string &symbol, Price price,
                               Quantity quantity) {
  std::lock_guard<std::mutex> lock(subscribersMutex_);
  if (subscribers_.find(symbol) == subscribers_.end()) {
    return;
  }

  std::stringstream ss;
  ss << "TRADE " << symbol << " " << price << " " << quantity << "\n";
  std::string msg = ss.str();

  for (int clientSocket : subscribers_[symbol]) {
    write(clientSocket, msg.c_str(), msg.length());
  }
}
