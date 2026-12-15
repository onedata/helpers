/**
 * @file status_test.cc
 * @author Bartosz Walkowicz
 * @copyright (C) 2026 Onedata (onedata.org)
 * @copyright This software is released under the MIT license cited in
 * 'LICENSE.txt'
 */

#include "messages.pb.h"
#include "messages/status.h"

#include <gtest/gtest.h>

#include <system_error>

TEST(StatusTest, everyValueOfTheEnumShouldHaveATranslation)
{
    const auto *codes = one::clproto::Status_Code_descriptor();

    for (int i = 0; i < codes->value_count(); ++i) {
        const auto *code = codes->value(i);
        // eproto translates to protocol_error, the code that a value
        // without a translation gets too
        if (code->number() == one::clproto::Status_Code_eproto)
            continue;

        one::clproto::Status msg;
        msg.set_code(static_cast<one::clproto::Status::Code>(code->number()));
        const one::messages::Status status{msg};

        EXPECT_NE(std::errc::protocol_error, status.code()) << code->name();
    }
}
