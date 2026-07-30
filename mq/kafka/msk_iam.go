// Copyright © 2024 OpenIM open source community. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package kafka

import (
	"context"
	"time"

	"github.com/IBM/sarama"
	"github.com/aws/aws-msk-iam-sasl-signer-go/signer"
	"github.com/openimsdk/tools/errs"
)

const saslMechanismAWSMSKIAM = "AWS_MSK_IAM"

const mskAuthTokenTimeout = 10 * time.Second

type authTokenGenerator func(context.Context, string) (string, error)

type mskAccessTokenProvider struct {
	region   string
	generate authTokenGenerator
}

func newMSKAccessTokenProvider(region string) sarama.AccessTokenProvider {
	return &mskAccessTokenProvider{
		region:   region,
		generate: generateMSKAuthToken,
	}
}

func (p *mskAccessTokenProvider) Token() (*sarama.AccessToken, error) {
	ctx, cancel := context.WithTimeout(context.Background(), mskAuthTokenTimeout)
	defer cancel()

	token, err := p.generate(ctx, p.region)
	if err != nil {
		return nil, errs.New("generate AWS MSK IAM auth token failed").Wrap()
	}
	return &sarama.AccessToken{Token: token}, nil
}

func generateMSKAuthToken(ctx context.Context, region string) (string, error) {
	token, _, err := signer.GenerateAuthToken(ctx, region)
	return token, err
}
